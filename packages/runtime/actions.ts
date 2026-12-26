import { HotEditBuffer } from './hot-edit-buffer.js';
import { compileMachineryExecution, processLogTarget } from '../ontology/process-definition.js';
import { documentChunkType } from '../ontology/documents.js';
import { scenarioMetadataType } from './scenario-metadata.js';
import { HotEdits, type PriorEdits } from './hot-edits.js';
import { ResourceReservations } from './resource-reservations.js';
import { z } from 'zod';
import { requireMachineryTransition } from './machinery-execution.js';
import { canonical, digest, Conflict, InvalidInput, LimitExceededError, PermissionDenied, NotFound, requireScope, type ExecutionActor } from '../core/identity.js';
import { isSharedScopeOwner } from './organizations.js';
import { timeOperation } from '../core/operation-timing.js';
import { validator } from '../ontology/model.js';
import { actionBatchSchema, type ActionCall, type ActionResultRead } from '../ontology/invocation.js';
import { PublishedOntology } from './metadata.js';
import { Access, type ScopedPrincipal } from './access.js';
import { objectRefSchema, ontologyName, type ObjectRef, type ScenarioReviewRule, type Value } from '../ontology/schema.js';
import { Database, type Sql } from './database.js';
import { resolveRuntimeId } from './runtime-id.js';
import { Objects } from './objects.js';
import { Functions, type FunctionContext, type ScenarioEvaluation } from './functions.js';
import { Effects, type ActionEffect } from './effects.js';
import { Scenarios, type ScenarioDecisionSupport } from './scenarios.js';
import { setExpressionSchema, type ObjectSets } from './object-sets.js';
import { checkScenario, lockEdits, recordScenarioAction, type ScenarioMutation } from './scenario-store.js';
import { JournalObjects, compensate, type ObjectChange, type LinkChange } from './action-journal.js';

import { actionEffects, changeDigest, evaluate } from './action-values.js';
import { effectHandlerName, webhookApprovalCapability, webhookApprovalDigest } from './action-webhooks.js';
import { PARequests } from './pa.js';
import { validateCognitive } from './cognitive-workflow.js';
import { ActionInputRequired, Clarification, actionContinuationSchema } from './clarification.js';
import { assertActionConfirmed } from './action-confirmation.js';
import { appendTrace } from './execution-trace.js';
import { capturingDecisionReads } from './decision-evidence.js';
import { withActionWriteBudget } from './provider-budgets.js';

type TaskExecution = NonNullable<FunctionContext['execution']>;
const mergeReceipt = (model: PublishedOntology, id: string, revision: number) => 'scenario-approval-merge:' + digest([model.release,id,revision]);
const reviewTarget = (rule: ScenarioReviewRule, input: Record<string, unknown>) => ({
  id: String(evaluate(rule.scenario, input)), revision: Number(evaluate(rule.expectedRevision, input)),
});

const MAX_OBJECT_LIST_PARAMETER_LENGTH = 500;

function parseObjectListParameter(raw: unknown, parameter: string): ObjectRef[] {
  if (!Array.isArray(raw)) {
    throw new InvalidInput(`Action objectListParameter ${parameter} must be an array of object references`);
  }
  if (raw.length > MAX_OBJECT_LIST_PARAMETER_LENGTH) {
    throw new LimitExceededError(
      `Action objectListParameter ${parameter} exceeds maximum length (${MAX_OBJECT_LIST_PARAMETER_LENGTH})`,
      { details: { parameter, limit: MAX_OBJECT_LIST_PARAMETER_LENGTH } },
    );
  }
  const seen = new Set<string>();
  const deduped: ObjectRef[] = [];
  for (const item of raw) {
    const parsed = objectRefSchema.parse(item);
    const key = canonical(parsed);
    if (seen.has(key)) continue;
    seen.add(key);
    deduped.push(parsed);
  }
  return deduped;
}

export type CommittedEffects = (model: PublishedOntology, owner: string, changes: readonly ObjectChange[]) => Promise<ActionEffect[]>;
export class Actions {
  private readonly hotEdits = new HotEdits();
  constructor(private readonly db: Database, private readonly functions: Functions, private readonly effects?: Effects,
    private readonly committedEffects?: CommittedEffects, private readonly scenarioDecisions?: ScenarioDecisionSupport<Record<string,unknown>,unknown>) {}
  /**
   * `context` is where the Action takes effect: in a Scenario, or on the live data. A merge replays a Scenario's Actions
   * inside the Scenario's view, but their edits take effect on the live data, so it checks them as live.
   */
  private async checkSubmission(objects: Objects, actionName: string, input: Record<string, unknown>, signal: AbortSignal, scenarioEvaluation?: ScenarioEvaluation,
    context: 'scenario' | 'live' = objects.model.scenario ? 'scenario' : 'live') {
    const { model, access } = objects;
    for (const condition of model.action(actionName).submissionCriteria) {
      if (condition.executionContext && condition.executionContext !== context) continue;
      const conditionFunction = model.functions.get(condition.function);
      if (conditionFunction?.source || conditionFunction?.edits) throw new Error('Submission criteria require read-only object functions');
      const parameters = Object.fromEntries(Object.entries(condition.arguments).map(([name, value]) => [name, evaluate(value, input)]));
      const allowed = await this.functions.invoke(model, condition.function, parameters, {
        principal: access.principal, objects, scenarioEvaluation, signal: AbortSignal.any([signal, AbortSignal.timeout(5000)]),
      });
      if (allowed !== true) throw new Conflict(condition.message ?? 'Action submission criteria are not satisfied');
    }
  }
  private async checkInput(objects: Objects, name: string, input: Record<string, unknown>, signal: AbortSignal, scenarioEvaluation?: ScenarioEvaluation,
    context?: 'scenario' | 'live') {
    const { model } = objects;
    signal.throwIfAborted();
    for (const [parameter, type] of Object.entries(model.action(name).objectParameters)) {
      if (input[parameter] === undefined || input[parameter] === null) continue;
      const ref = objectRefSchema.parse(input[parameter]);
      if (!model.implements(ref.type, type)) throw new InvalidInput('Action input type does not satisfy its contract');
      await objects.read(ref);
    }
    for (const [parameter, type] of Object.entries(model.action(name).objectListParameters ?? {})) {
      if (input[parameter] === undefined || input[parameter] === null) continue;
      const refs = parseObjectListParameter(input[parameter], parameter);
      for (const ref of refs) {
        if (!model.implements(ref.type, type)) throw new InvalidInput('Action list input type does not satisfy its contract');
        await objects.read(ref);
      }
      input[parameter] = refs;
    }
    for (const rule of model.action(name).rules ?? []) {
      if (rule.op !== 'reviewScenario') continue;
      const { id, revision } = reviewTarget(rule, input);
      await new Scenarios(this.db).reviewActionOwner(objects.access, model, id, revision, rule.review.kind, objects.client);
    }
    const verifyMachineryOutcome = await requireMachineryTransition(objects, name, input);
    await this.checkSubmission(objects, name, input, signal, scenarioEvaluation, context);
    return verifyMachineryOutcome;
  }
  resolve(access: Access, model: PublishedOntology, call: ActionCall) {
    const target = call.interface;
    if (!target) return { action: call.action!, input: call.input };
    access.definition(model, 'interface', target.type);
    if (target.object) {
      access.definition(model, 'object', target.object.type);
      return model.resolveAction(target.object, target.type, target.action, call.input);
    }
    if (target.implementation) {
      access.definition(model, 'object', target.implementation);
      return model.resolveTypeAction(target.implementation, target.type, target.action, call.input);
    }
    const inferred = model.inferInterfaceActionTarget(target.type, target.action, call.input);
    if (!inferred) {
      throw new InvalidInput('Select an existing object or an implementing Object Type');
    }
    access.definition(model, 'object', inferred.type);
    return model.resolveAction(inferred, target.type, target.action, call.input);
  }
  private assertCurrentRuntime(model: PublishedOntology) {
    if (model.runtimeId !== resolveRuntimeId(this.db, model.document.id)) {
      throw new Conflict('Historical Actions are read-only');
    }
  }
  private async requireActive(model: PublishedOntology, client?: Sql) {
    this.assertCurrentRuntime(model);
    if ((await this.db.query(`SELECT release FROM ${this.db.schema}.ontology WHERE id=$1`,
      [model.document.id], client)).rows[0]?.release !== model.release)
      throw new Conflict('Historical and prepared Actions are read-only');
  }
  /** Pin a single live merge to the owner, publication and exact submitted revision. */
  private async authorizeReviewMerge(access: Access, model: PublishedOntology, id: string, revision: number, raw: unknown, client: Sql) {
    requireScope(access.principal,'ontology:write');
    const call = z.strictObject({ action: z.string(), input: z.record(z.string(),z.unknown()) }).parse(raw);
    const action = model.action(call.action), rule = action.rules?.[0];
    if (action.function || action.effects?.length || action.rules?.length !== 1 || rule?.op !== 'applyScenario')
      throw new InvalidInput('Choose a published merge Action with one applyScenario rule and no external effects');
    access.action(model,call.action);
    const input = validator(action.parameters).parse(call.input) as Record<string,unknown>;
    if (evaluate(rule.scenario,input) !== id || evaluate(rule.expectedRevision,input) !== revision)
      throw new Conflict('The authorized merge must name the submitted Scenario and its new revision');
    const grant = { action:call.action, input, revision, principal:access.principal };
    const saved = await this.db.query(`UPDATE ${this.db.schema}.scenarios SET review_merge_authorization=$4
      WHERE id=$1 AND owner=$2 AND revision=$3 AND release=$5 AND state='open' AND kind='persisted' AND workflow_run_id IS NULL`,
      [id,access.principal.owner,revision,grant,model.release],client);
    if (!saved.rowCount) throw new Conflict('Scenario changed before authorizing the merge');
  }

  private async applyAuthorizedReviewMerge(reviewer: Access, model: PublishedOntology, id: string, revision: number, client: Sql, signal: AbortSignal) {
    await reviewer.refresh(client);
    const result = await this.db.query<{owner:string;review_merge_authorization:{ action:string;input:Record<string,unknown>;revision:number;principal:ScopedPrincipal } | null}>(
      `SELECT owner,review_merge_authorization FROM ${this.db.schema}.scenarios WHERE id=$1 AND release=$2 AND revision=$3
        AND state='open' AND kind='persisted' AND workflow_run_id IS NULL AND reviewers ? $4
        AND (owner NOT LIKE 'org:%' OR owner=ANY($5::text[])) FOR UPDATE`,
      [id,model.release,revision,reviewer.actorOwner,reviewer.readableScopes],client);
    const row = result.rows[0], grant = row?.review_merge_authorization;
    if (!row || !grant || grant.revision !== revision || grant.principal.owner !== row.owner)
      throw new Conflict('No owner-authorized merge for this Scenario revision');
    const requestId = mergeReceipt(model,id,revision);
    const rlsOwner = isSharedScopeOwner(row.owner) ? (grant.principal.actorOwner ?? row.owner) : row.owner;
    const sessionOpts = { memberAccess: Boolean(grant.principal.memberAccess), ontology: model.document.id };
    await this.db.withOwner(
      rlsOwner,
      () => this.db.withTransactionOwner(client, rlsOwner, async () => {
        const owner = await Access.load(this.db, grant.principal, client);
        requireScope(owner.principal, 'ontology:write');
        await this.execute(owner, model, grant.action, grant.input, requestId, undefined, undefined, signal,
          { kind: 'client', id: reviewer.principal.clientId ?? reviewer.principal.owner }, undefined, client);
        await this.db.query(`UPDATE ${this.db.schema}.scenarios SET review_merge_authorization=NULL WHERE id=$1 AND owner=$2`, [id, row.owner], client);
      }, sessionOpts),
      sessionOpts,
    );
  }
  private lockRequest(client: Sql, model: PublishedOntology, owner: string, requestId: string) {
    return this.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
      [this.db.lockKey('action', owner, model.scenario ?? 'main', requestId)], client);
  }
  private async refreshAndRequireActive(access: Access, model: PublishedOntology, client?: Sql) {
    const row = (await this.db.query<{ security_epoch: string | null; active_release: string | null }>(
      `SELECT
         (SELECT epoch::text FROM ${this.db.schema}.security_epoch WHERE singleton=true) AS security_epoch,
         (SELECT release FROM ${this.db.schema}.ontology WHERE id=$1) AS active_release`,
      [model.document.id],
      client,
    )).rows[0];
    await access.refreshAtEpoch(row?.security_epoch ?? undefined, client);
    this.assertCurrentRuntime(model);
    if (row?.active_release !== model.release) throw new Conflict('Historical and prepared Actions are read-only');
  }
  async validateSubmission(access: Access, model: PublishedOntology, call: ActionCall, client: Sql, signal: AbortSignal) {
    if (!model.scenario) {
      await this.refreshAndRequireActive(access, model, client);
    } else {
      await access.refresh(client);
      await this.requireActive(model, client);
      await checkScenario(this.db, model, access.principal.owner, client);
    }
    const { action, input } = this.resolve(access, model, call);
    access.action(model, action);
    if (!model.actions.has(action)) throw new NotFound('Action is unavailable');
    const parameters = validator(model.action(action).parameters).parse(input) as Record<string, unknown>;
    await this.checkInput(new Objects(this.db, model, access, client), action, parameters, signal);
    return action;
  }
  async validate(access: Access, model: PublishedOntology, call: ActionCall, signal = AbortSignal.timeout(30_000)) {
    const selected = await this.db.transaction(async client => {
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY', [], client);
      return this.validateSubmission(access, model, call, client, signal);
    });
    const requirements = access.dataRequirements();
    const ontologies = [...new Set(requirements.map(requirement => requirement.ontology))];
    await access.refresh(undefined, ontologies.length ? ontologies : undefined);
    if (!(await access.checkReturnRequirements(requirements))) throw new PermissionDenied('Result permissions changed');
    return { valid: true as const, phase: 'submission' as const, action: selected, release: model.release };
  }
  async applyBatch(access: Access, model: PublishedOntology, raw: unknown, signal = AbortSignal.timeout(120_000)) {
    const { actions } = actionBatchSchema.parse(raw);
    if (model.scenario) throw new Conflict('Action batches require the live Ontology');
    const items = await this.db.transaction(async client => {
      await this.refreshAndRequireActive(access, model, client);
      const submissions = actions.map(({ requestId, ...call }) => {
        const { action, input } = this.resolve(access, model, call);
        access.action(model, action);
        if (!model.actions.has(action)) throw new NotFound('Action is unavailable');
        const definition = model.action(action);
        if (definition.function || definition.effects?.length || definition.rules?.some(rule => rule.op === 'applyScenario' || rule.op === 'reviewScenario'))
          throw new Conflict('Action batches require declarative rules without declared effects or Scenario lifecycle changes');
        return { requestId, action, input };
      });
      // Lock every request in sorted order in one round trip before taking the owner write lock.
      signal.throwIfAborted();
      const sortedRequestKeys = [...new Set(submissions.map(item => item.requestId))]
        .sort()
        .map(requestId => this.db.lockKey('action', access.principal.owner, model.scenario ?? 'main', requestId));
      if (sortedRequestKeys.length) {
        await this.db.query(
          'SELECT pg_advisory_xact_lock(hashtextextended(key,0)) FROM unnest($1::text[]) AS keys(key)',
          [sortedRequestKeys],
          client,
        );
      }
      const committed = [];
      for (const { action, input, requestId } of submissions)
        committed.push({ requestId, result: await this.execute(access, model, action, input, requestId,
          undefined, undefined, signal, undefined, undefined, client, undefined, { accessFresh: true, modelFresh: true }) });
      return committed;
    });
    return { release: model.release, items };
  }

  async executeInterfaceAction(
    access: Access,
    model: PublishedOntology,
    sets: ObjectSets,
    raw: unknown,
    signal = AbortSignal.timeout(120_000),
  ) {
    const parsed = executeInterfaceActionSchema.parse(raw);
    requireScope(access.principal, 'ontology:write');
    access.definition(model, 'interface', parsed.interface);
    const ifaceDef = model.interfaces.get(parsed.interface);
    if (!ifaceDef || !ifaceDef.actions[parsed.action]) {
      throw new NotFound('Interface action is unavailable');
    }

    const targets: ObjectRef[] = [];
    const seen = new Set<string>();
    const pushTarget = (ref: ObjectRef) => {
      const key = canonical(ref);
      if (seen.has(key)) return;
      seen.add(key);
      targets.push(ref);
    };

    if (parsed.object) {
      pushTarget(parsed.object);
    } else if (parsed.objects) {
      for (const ref of parsed.objects) pushTarget(ref);
    } else if (parsed.set) {
      const selectionKey =
        'interface-action-set:' +
        digest([model.document.id, model.release, model.scenario ?? null, parsed.requestId]);
      const requestDigest = digest({
        interface: parsed.interface,
        action: parsed.action,
        set: parsed.set,
        maxObjects: parsed.maxObjects,
        parameters: parsed.parameters,
        scenarioId: model.scenario ?? null,
      });
      const existingSelection = await this.db.withOwner(access.principal.owner, async () =>
        (
          await this.db.query<{ scope_digest: string; result: ObjectRef[] | null }>(
            `SELECT scope_digest, result FROM ${this.db.schema}.external_operations WHERE owner = $1 AND operation_key = $2`,
            [access.principal.owner, selectionKey],
          )
        ).rows[0],
      );
      if (existingSelection) {
        if (existingSelection.scope_digest !== requestDigest) {
          throw new Conflict('Request ID already used by another Interface Action');
        }
        for (const ref of existingSelection.result ?? []) pushTarget(objectRefSchema.parse(ref));
      } else {
        let cursor: string | undefined;
        do {
          signal.throwIfAborted();
          const page = await sets.evaluate(access, model, {
            set: parsed.set,
            view: parsed.interface,
            limit: Math.min(100, parsed.maxObjects),
            ...(cursor ? { cursor } : {}),
          });
          for (const item of page.items) {
            pushTarget(item.ref);
            if (targets.length > parsed.maxObjects) {
              throw new LimitExceededError(
                `Interface action ObjectSet matched more than maxObjects (${parsed.maxObjects})`,
                { details: { limit: parsed.maxObjects } },
              );
            }
          }
          cursor = page.cursor;
        } while (cursor);
        const persisted = await this.db.withOwner(access.principal.owner, async () => {
          await this.db.query(
            `INSERT INTO ${this.db.schema}.external_operations(owner, operation_key, scope_digest, state, result)
             VALUES ($1, $2, $3, 'confirmed', $4::jsonb)
             ON CONFLICT (owner, operation_key) DO NOTHING`,
            [access.principal.owner, selectionKey, requestDigest, JSON.stringify(targets)],
          );
          return (
            await this.db.query<{ scope_digest: string; result: ObjectRef[] | null }>(
              `SELECT scope_digest, result FROM ${this.db.schema}.external_operations WHERE owner = $1 AND operation_key = $2`,
              [access.principal.owner, selectionKey],
            )
          ).rows[0];
        });
        if (persisted) {
          if (persisted.scope_digest !== requestDigest) {
            throw new Conflict('Request ID already used by another Interface Action');
          }
          targets.length = 0;
          seen.clear();
          for (const ref of persisted.result ?? []) pushTarget(objectRefSchema.parse(ref));
        }
      }
    }

    if (targets.length === 0) {
      return {
        release: model.release,
        interface: parsed.interface,
        action: parsed.action,
        scenarioId: model.scenario ?? null,
        count: 0,
        items: [] as { target: ObjectRef; resolvedAction: string; requestId: string; result: ObjectRef }[],
      };
    }

    const prepared = targets.map(target => {
      const itemRequestId =
        targets.length === 1 && parsed.object
          ? parsed.requestId
          : `${parsed.requestId}:${digest([target.type, target.id]).slice(0, 11)}`;
      const resolved = this.resolve(access, model, {
        interface: { type: parsed.interface, action: parsed.action, object: target },
        input: parsed.parameters,
      });
      return { target, itemRequestId, resolvedAction: resolved.action, resolvedInput: resolved.input };
    });

    const canAtomicLiveBatch =
      !model.scenario
      && prepared.length > 1
      && prepared.every(({ resolvedAction }) => {
        const def = model.actions.get(resolvedAction);
        return Boolean(
          def
          && !def.function
          && !def.effects?.length
          && !def.rules?.some(rule => rule.op === 'applyScenario' || rule.op === 'reviewScenario'),
        );
      });

    if (canAtomicLiveBatch) {
      const batchResult = await this.applyBatch(
        access,
        model,
        {
          actions: prepared.map(item => ({
            action: item.resolvedAction,
            input: item.resolvedInput,
            requestId: item.itemRequestId,
          })),
        },
        signal,
      );
      const resultByReq = new Map(batchResult.items.map(item => [item.requestId, item.result]));
      return {
        release: model.release,
        interface: parsed.interface,
        action: parsed.action,
        scenarioId: null,
        count: prepared.length,
        items: prepared.map(item => ({
          target: item.target,
          resolvedAction: item.resolvedAction,
          requestId: item.itemRequestId,
          result: resultByReq.get(item.itemRequestId)!,
        })),
      };
    }

    const items: { target: ObjectRef; resolvedAction: string; requestId: string; result: ObjectRef }[] = [];
    for (const item of prepared) {
      signal.throwIfAborted();
      const result = await this.apply(
        access,
        model,
        item.resolvedAction,
        item.resolvedInput,
        item.itemRequestId,
        undefined,
        undefined,
        signal,
      );
      items.push({
        target: item.target,
        resolvedAction: item.resolvedAction,
        requestId: item.itemRequestId,
        result,
      });
    }
    return {
      release: model.release,
      interface: parsed.interface,
      action: parsed.action,
      scenarioId: model.scenario ?? null,
      count: items.length,
      items,
    };
  }
  apply(access: Access, model: PublishedOntology, actionName: string, raw: Record<string, unknown>, requestId: string, beforeCommit?: (client: Sql) => Promise<void>, execution?: FunctionContext['execution'], signal = AbortSignal.timeout(120000), executor?: ExecutionActor, scenarioEvaluation?: ScenarioEvaluation, hints?: { accessFresh?: boolean; modelFresh?: boolean }) {
    const run = (client?: Sql, prior?: PriorEdits) => withActionWriteBudget(model.document.id,actionName,
      () => this.execute(access, model, actionName, raw, requestId, beforeCommit, execution, signal, executor, scenarioEvaluation, client, prior, hints));
    return timeOperation('action_apply', async () => {
      // Staged evaluations, Functions, multi-object rules and effects keep their original transaction boundaries.
      const action = model.actions.get(actionName);
      const rule = action?.rules?.length === 1 ? action.rules[0] : undefined;
      if (!action || rule?.op !== 'editObject' || model.scenario || model.evaluation ||
          scenarioEvaluation || capturingDecisionReads() || action.reservation || action.function || action.effects?.length || action.submissionCriteria.length
          || (action.objectListParameters && Object.keys(action.objectListParameters).length > 0)) return run();
      if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return run();
      const target = objectRefSchema.safeParse(evaluate(rule.object, raw));
      if (!target.success || !model.objects.has(target.data.type)) return run();
      const ref = target.data, key = this.db.lockKey('object', model.projection, access.principal.owner, ref.type, ref.id);
      const verify = async (client: Sql) => { signal.throwIfAborted(); await beforeCommit?.(client); };
      const buffered = !beforeCommit && !execution && ref.type!==documentChunkType && ref.type!==scenarioMetadataType &&
        !processLogTarget(model,ref.type) && !compileMachineryExecution(model).byAction.has(actionName) &&
        model.objectUniqueKeys(ref.type).length === 0 &&
        !Object.values(model.object(ref.type).properties).some(property=>property.derived) &&
        Object.keys(action.objectParameters).every(parameter=>{
          if (raw[parameter] === undefined || raw[parameter] === null) return true;
          const argument=objectRefSchema.safeParse(raw[parameter]);
          return argument.success && argument.data.type===ref.type && argument.data.id===ref.id;
        });
      const editedFields = Object.keys(rule.properties);
      const fieldCas = Boolean(rule.expectedProperties && editedFields.every(name => Object.hasOwn(rule.expectedProperties!, name)));
      const edit = { run, verify, buffered, fieldCas, access, requestId, signal, revision: Number(evaluate(rule.expectedRevision, raw)), fields: editedFields };
      return this.hotEdits.submit(key, edit, items => this.db.objectScopedTransaction(async client => {
        const ids = [...new Set(items.map(item => item.requestId))].sort();
        const owner = access.principal.owner;
        const keys = ids.map(id => this.db.lockKey('action',owner,'main',id));
        await this.db.query('SELECT pg_advisory_xact_lock(hashtextextended(key,0)) FROM unnest($1::text[]) AS keys(key)', [keys], client);
        this.assertCurrentRuntime(model);
        await new Objects(this.db, model, access, client).lockWrites();
        await this.db.lockObjects(client, [key], 'exclusive');
        const principals = items.map(item => item.access);
        const uniquePrincipals = [...new Set(principals)];
        const meta = (await this.db.query<{
          security_epoch: string | null;
          saved: { request_id: string; digest: string; result: ObjectRef }[];
        }>(
          `SELECT
             (SELECT epoch::text FROM ${this.db.schema}.security_epoch WHERE singleton=true) AS security_epoch,
             coalesce(
               (SELECT jsonb_agg(jsonb_build_object('request_id', request_id, 'digest', digest, 'result', result))
                  FROM ${this.db.schema}.actions WHERE owner=$1 AND request_id=ANY($2::text[])),
               '[]'::jsonb
             ) AS saved`,
          [owner, ids],
          client,
        )).rows[0];
        for (const p of uniquePrincipals) await p.refreshAtEpoch(meta?.security_epoch ?? undefined, client);
        const prior: PriorEdits = new Map((meta?.saved ?? []).map(row => [row.request_id, row]));
        const apply = async () => {
          const results = [];
          for (const item of items) results.push(await item.run(client,prior));
          return results;
        };
        const results = items.every(item=>item.buffered)
          ? await HotEditBuffer.run(this.db,client,model,owner,ref,apply) : await apply();
        await Access.refreshGroup(principals,client);
        for (const item of items) await item.verify(client);
        return results;
      }, actionName));
    }, actionName);
  }
  private async execute(access: Access, model: PublishedOntology, actionName: string, raw: Record<string, unknown>,
    requestId: string, beforeCommit: ((client: Sql) => Promise<void>) | undefined, execution: FunctionContext['execution'],
    signal: AbortSignal, executor: ExecutionActor | undefined, scenarioEvaluation: ScenarioEvaluation | undefined,
    batchClient?: Sql, hotPrior?: PriorEdits, hints?: { accessFresh?: boolean; modelFresh?: boolean }) {
    const principal = access.principal;
    const actor: ExecutionActor = executor ?? execution?.executor ?? (execution
      ? { kind: 'agent', id: 'eigos-ontology-agent' }
      : { kind: 'client', id: principal.clientId ?? principal.owner });
    const suppliedClient = scenarioEvaluation?.client ?? batchClient;
    const transaction = <T>(run: (client: Sql) => Promise<T>) =>
      suppliedClient ? run(suppliedClient) : this.db.transaction(run);
    const isApplyScenario = Boolean(model.actions.get(actionName)?.rules?.some(rule => rule.op === 'applyScenario'));
    if (!hotPrior && !model.evaluation && !hints?.accessFresh && !hints?.modelFresh && !isApplyScenario) {
      const row = (await this.db.query<{ security_epoch: string | null; active_release: string | null }>(
        `SELECT
           (SELECT epoch::text FROM ${this.db.schema}.security_epoch WHERE singleton=true) AS security_epoch,
           (SELECT release FROM ${this.db.schema}.ontology WHERE id=$1) AS active_release`,
        [model.document.id],
        suppliedClient,
      )).rows[0];
      await access.refreshAtEpoch(row?.security_epoch ?? undefined, suppliedClient);
      access.action(model, actionName);
      this.assertCurrentRuntime(model);
      if (row?.active_release !== model.release) throw new Conflict('Historical and prepared Actions are read-only');
    } else {
      if (!hotPrior && !hints?.accessFresh) await access.refresh(suppliedClient);
      access.action(model, actionName);
      if (model.evaluation) {
        this.assertCurrentRuntime(model);
        if (!model.scenario || scenarioEvaluation?.client !== model.evaluation.client)
          throw new Conflict('Prepared Actions require a temporary Scenario evaluation');
      } else if (!hotPrior) {
        if (hints?.modelFresh) {
          this.assertCurrentRuntime(model);
        } else {
          await this.requireActive(model, suppliedClient);
        }
      }
    }
    const action = model.action(actionName), input = validator(action.parameters).parse(raw) as Record<string, unknown>;
    const reviews = action.rules?.filter(rule => rule.op === 'reviewScenario') ?? [];
    const scenarios = new Scenarios(this.db, this.scenarioDecisions);
    if (scenarioEvaluation && (!model.scenario || execution || action.rules?.some(rule => rule.op === 'applyScenario')))
      throw new Conflict('Scenario evaluation requires a staged Action');
    const agentWebhook = !model.scenario && action.effects?.some(effect => 'webhook' in effect) &&
      (execution || actor.kind !== 'client');
    const approvedWebhook = agentWebhook ? actionContinuationSchema.safeParse(execution?.task.input.placeContinuation) : undefined;
    if (agentWebhook && (!approvedWebhook?.success || !execution || !model.objects.has('ActionConfirmation') ||
        approvedWebhook.data.pending?.capability !== webhookApprovalCapability ||
        approvedWebhook.data.pending.purpose !== 'authorization' ||
        approvedWebhook.data.action !== actionName || approvedWebhook.data.requestId !== requestId ||
        digest(validator(action.parameters).parse(approvedWebhook.data.input)) !== digest(input)))
      throw new PermissionDenied('A Source webhook requires explicit approval for this Action request');
    if (action.effects?.length && !model.scenario) {
      if (!this.effects) throw new Error('Action effects require a configured dispatcher');
      this.effects.check(action.effects.map(effectHandlerName));
    }
    const fingerprint = digest({ release: model.release, action: actionName, input });
    const declaredEffects: ActionEffect[] = [];
    const validateAction = async (prefix: Objects, name: string, stagedInput: Record<string, unknown>) => {
      const staged = prefix.model.action(name);
      const parameters = validator(staged.parameters).parse(stagedInput) as Record<string, unknown>;
      // A merge's replay runs in the Scenario's view, but its edits take effect on the live data.
      await this.checkInput(prefix, name, parameters, signal, undefined, 'live');
    };
    const journal = model.scenario ? 'scenario_actions' : 'actions';
    const priorResult = (client: Sql = scenarioEvaluation?.client ?? this.db.pool) => this.db.query(`SELECT digest,result FROM ${this.db.schema}.${journal} WHERE owner=$1 AND request_id=$2${model.scenario ? ' AND scenario_id=$3' : ''}`, [principal.owner, requestId, ...(model.scenario ? [model.scenario] : [])], client);
    // Live commits lock only the objects they touch; one whose conflicts objects cannot bound reruns exclusively.
    // Scenario edits, merges, batches and evidence-recording reads keep the exclusive lock.
    const shared = !suppliedClient && !model.scenario && !capturingDecisionReads() && !reviews.length && !action.rules?.some(rule => rule.op === 'applyScenario');
    // A commit waiting behind a long edit lock retries within its deadline; a supplied transaction cannot rerun.
    const commitTransaction = <T>(run: (client: Sql) => Promise<T>) => suppliedClient ? transaction(run)
      : this.db.waitForLocks(() => shared ? this.db.objectScopedTransaction(run, actionName) : transaction(run), signal);
    const commit = (write?: (objects: Objects) => Promise<ObjectRef>) => commitTransaction(async client => {
      // The request key serializes only duplicate submissions of this action.
      if (!batchClient) await this.lockRequest(client, model, principal.owner, requestId);
      await beforeCommit?.(client);
      const change: NonNullable<Objects['change']> = {
        action: actionName, requestId, inputDigest: fingerprint, taskId: execution?.task.id, executor: actor,
        validateWorkflow: (objects, validation, object) =>
          validateCognitive(this.functions, { objects, principal: access.principal, signal }, validation, object),
        scenarioEdits: model.scenario ? [] as ScenarioMutation[] : undefined };
      const objects = model.scenario ? new Objects(this.db, model, access, client,change) : new JournalObjects(this.db,model,access,client,change);
      const previousReview = reviews.length ? await priorResult(client) : undefined;
      if (reviews.length && !previousReview?.rowCount) {
        // Two reviewers may review each other's Scenarios concurrently. Acquire both owner edit locks in the same order.
        const owners = new Set([principal.owner]);
        for (const rule of reviews) {
          const { id, revision } = reviewTarget(rule, input);
          const owner = await scenarios.reviewActionOwner(access, model, id, revision, rule.review.kind, client);
          owners.add(owner);
          if (rule.review.kind === 'approve' && rule.review.applyAuthorizedMerge)
            await this.lockRequest(client,model,owner,mergeReceipt(model,id,revision));
        }
        for (const owner of [...owners].sort()) await lockEdits(this.db, model, owner, client);
      }
      await objects.lockWrites();
      // Independent engines use the same lock. Taking write mode before reading the single target
      // avoids two cold writers both trying to upgrade a shared lock.
      const directEdit = action.rules?.length === 1 ? action.rules[0] : undefined;
      if (!hotPrior && this.db.objectScoped(client) && directEdit?.op === 'editObject') {
        const target = objectRefSchema.parse(evaluate(directEdit.object,input));
        await this.db.lockObjects(client,[this.db.lockKey('object',model.projection,principal.owner,target.type,target.id)],'exclusive');
      }
      const previous = hotPrior ? hotPrior.get(requestId) : (previousReview ?? await priorResult(client)).rows[0];
      if (previous) {
        if (previous.digest !== fingerprint) throw new Conflict('Request ID already used with different action input');
        signal.throwIfAborted(); if (!hotPrior) await access.refresh(client); await beforeCommit?.(client);
        return objectRefSchema.parse(previous.result);
      }
      if (approvedWebhook?.success && execution) {
        const proof = webhookApprovalDigest(model, actionName, requestId, input);
        const approval = await this.db.query(`SELECT 1 FROM ${this.db.schema}.pa_requests
          WHERE id=$1 AND task_id=$2 AND owner=$3 AND request->>'capability'=$4
            AND request->>'actionRequestId'=$5 AND request->>'purpose'='authorization'
            AND request#>>'{input,digest}'=$6 AND response->>'digest'=$6 AND response->'approved'='true'::jsonb`,
        [approvedWebhook.data.pending!.id, execution.task.id, principal.owner, webhookApprovalCapability, requestId, proof], client);
        if (!approval.rowCount) throw new PermissionDenied('The original Action webhook was not approved');
        await assertActionConfirmed(this.db, model, execution.task, approvedWebhook.data, client);
      }
      const verifyMachineryOutcome = await this.checkInput(objects, actionName, input, signal, scenarioEvaluation);
      if (action.reservation) await new ResourceReservations(this.db).forAction(objects,actionName,input,requestId,'commit');
      const ref = (value: { type: string; id: Value }, env: Record<string, unknown> = input): ObjectRef =>
        objectRefSchema.parse({ type: value.type, id: evaluate(value.id, env) });
      const endpointRef = (
        value: { type: string; id: Value } | { parameter: string; path?: string[] },
        env: Record<string, unknown> = input,
      ): ObjectRef => ('type' in value ? ref(value, env) : objectRefSchema.parse(evaluate(value, env)));
      for (const rule of action.rules ?? []) {
        if (rule.op === 'addLink') {
          const properties = rule.properties
            ? Object.fromEntries(Object.entries(rule.properties).map(([name, value]) => [name, evaluate(value, input)]))
            : undefined;
          await objects.link({
            type: rule.link,
            from: ref(rule.from),
            to: ref(rule.to),
            ...(properties ? { properties } : {}),
          });
        }
        else if(rule.op==='removeLink')await objects.unlink({type:rule.link,from:ref(rule.from),to:ref(rule.to)});
        else if(rule.op==='deleteObject')await objects.remove(objectRefSchema.parse(evaluate(rule.object,input)),Number(evaluate(rule.expectedRevision,input)));
        else if(rule.op==='applyScenario')await scenarios.mergeInto(objects,String(evaluate(rule.scenario,input)),Number(evaluate(rule.expectedRevision,input)),{objects:rule.objectTypes,links:rule.linkTypes,validateAction});
        else if (rule.op === 'reviewScenario') {
          const { id, revision } = reviewTarget(rule, input), review = rule.review;
          if (review.kind === 'submit') {
            const submitted = await scenarios.inviteReviewers(access, model, id, revision, evaluate(review.reviewers, input) as string[], client);
            if (review.authorizeMerge) await this.authorizeReviewMerge(access, model, id, submitted.revision, evaluate(review.authorizeMerge,input), client);
          } else {
            const snapshot = String(evaluate(review.snapshot, input));
            if (review.kind === 'approve') {
              const decision = review.decision && evaluate(review.decision, input);
              await scenarios.approveReview(access, model, id, revision, snapshot,
                z.record(z.string(),z.unknown()).optional().parse(decision), client);
              if (review.applyAuthorizedMerge) await this.applyAuthorizedReviewMerge(access,model,id,revision,client,signal);
            } else await scenarios.rejectReview(access, model, id, revision, snapshot, client);
          }
        }
        else if (rule.op === 'forEachObject') {
          const rawList = input[rule.list];
          const items = rawList === undefined || rawList === null ? [] : parseObjectListParameter(rawList, rule.list);
          for (const itemRef of items) {
            const itemEnv: Record<string, unknown> = { ...input, [rule.itemParameter]: itemRef };
            for (const sub of rule.rules) {
              if (sub.op === 'addLink') {
                const properties = sub.properties
                  ? Object.fromEntries(Object.entries(sub.properties).map(([name, value]) => [name, evaluate(value, itemEnv)]))
                  : undefined;
                await objects.link({
                  type: sub.link,
                  from: endpointRef(sub.from, itemEnv),
                  to: endpointRef(sub.to, itemEnv),
                  ...(properties ? { properties } : {}),
                });
              } else if (sub.op === 'removeLink') {
                await objects.unlink({
                  type: sub.link,
                  from: endpointRef(sub.from, itemEnv),
                  to: endpointRef(sub.to, itemEnv),
                });
              } else if (sub.op === 'deleteObject') {
                const target = objectRefSchema.parse(evaluate(sub.object, itemEnv));
                const rev = sub.expectedRevision !== undefined
                  ? Number(evaluate(sub.expectedRevision, itemEnv))
                  : (await objects.read(target)).revision;
                await objects.remove(target, rev);
              } else if (sub.op === 'editStruct') {
                const target = objectRefSchema.parse(evaluate(sub.object, itemEnv));
                const current = await objects.read(target);
                const before = current.properties[sub.property];
                if (!before || typeof before !== 'object' || Array.isArray(before)) throw new Conflict('Struct property is unavailable');
                const fields = Object.fromEntries(Object.entries(sub.fields).map(([name, value]) => [name, evaluate(value, itemEnv)]));
                const rev = sub.expectedRevision !== undefined ? Number(evaluate(sub.expectedRevision, itemEnv)) : current.revision;
                await objects.edit(target, rev, { [sub.property]: { ...before, ...fields } });
              } else if (sub.op === 'editObject') {
                const target = objectRefSchema.parse(evaluate(sub.object, itemEnv));
                const fields = Object.fromEntries(Object.entries(sub.properties).map(([name, value]) => [name, evaluate(value, itemEnv)]));
                const expected = sub.expectedProperties && Object.fromEntries(Object.entries(sub.expectedProperties)
                  .map(([name, value]) => [name, evaluate(value, itemEnv)]));
                const rev = sub.expectedRevision !== undefined
                  ? Number(evaluate(sub.expectedRevision, itemEnv))
                  : (await objects.read(target)).revision;
                await objects.edit(target, rev, fields, expected);
              }
            }
          }
        }
        else if(rule.op==='editStruct'){
          const target=objectRefSchema.parse(evaluate(rule.object,input)),current=await objects.read(target),before=current.properties[rule.property];
          if(!before||typeof before!=='object'||Array.isArray(before))throw new Conflict('Struct property is unavailable');
          const fields=Object.fromEntries(Object.entries(rule.fields).map(([name,value])=>[name,evaluate(value,input)]));
          await objects.edit(target,Number(evaluate(rule.expectedRevision,input)),{[rule.property]:{...before,...fields}});
        }else {
          const fields = Object.fromEntries(Object.entries(rule.properties).map(([name, value]) => [name, evaluate(value, input)]));
          if (rule.op === 'createObject') await objects.create(ref(rule.object), fields);
          else {
            const target = objectRefSchema.parse(evaluate(rule.object, input));
            const expected = rule.expectedProperties && Object.fromEntries(Object.entries(rule.expectedProperties)
              .map(([name,value]) => [name,evaluate(value,input)]));
            await objects.edit(target, Number(evaluate(rule.expectedRevision,input)), fields, expected);
          }
        }
      }
      const result = write
        ? objectRefSchema.parse(await write(objects))
        : endpointRef(action.result!);
      await verifyMachineryOutcome();
      const buffer=HotEditBuffer.for(client,model,principal.owner);
      const pendingEffects = [...declaredEffects];
      if (model.scenario) {
        await recordScenarioAction(objects, actionName, input, result, requestId);
      } else if (objects instanceof JournalObjects) {
        const changes=await objects.changes();
        if (change.reviewedChangeDigest && change.reviewedChangeDigest !== changeDigest(
          changes.objects.map(({ ref, before, after }) => ({ ref, before: before?.properties ?? null, after: after?.properties ?? null })),
          changes.links.map(({ edge, after }) => ({ edge, removed: !after })),
        )) throw new Conflict('The committed changes differ from the reviewed Scenario delta');
        if (buffer) buffer.receipt(requestId,actionName,fingerprint,result,actor,change.taskId,changes.objects,changes.links,access.actorOwner);
        else await this.db.query(`WITH receipt AS (
            INSERT INTO ${this.db.schema}.actions(owner,request_id,digest,action,release,result,executor_kind,executor_id,task_id)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
          ) INSERT INTO ${this.db.schema}.action_changes(owner,request_id,release,action,result,objects,links)
            VALUES($1,$2,$5,$4,$6,$10,$11)`,
          [principal.owner, requestId, fingerprint, actionName, model.release, result, actor.kind, actor.id,
            change.taskId ?? null, JSON.stringify(changes.objects), JSON.stringify(changes.links)], client);
        hotPrior?.set(requestId, {digest:fingerprint,result});
        if(this.committedEffects) {
          // Extension callbacks keep their ordinary transaction view, including the original receipt.
          if (buffer) await buffer.flushChanges();
          pendingEffects.push(...await this.committedEffects(model, principal.owner, changes.objects));
        }
      } else if (!buffer) {
        await this.db.query(
          `INSERT INTO ${this.db.schema}.actions(owner,request_id,digest,action,release,result,executor_kind,executor_id,task_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
          [principal.owner, requestId, fingerprint, actionName, model.release, result, actor.kind, actor.id, change.taskId ?? null], client);
        hotPrior?.set(requestId, {digest:fingerprint,result});
      }
      if (!model.scenario) {
        if (change.reviewedChangeDigest && pendingEffects.length)
          throw new Conflict('Workflow merge cannot dispatch effects outside the reviewed declaration');
        pendingEffects.push(...actionEffects(model, actionName, input));
        if (pendingEffects.length) {
          if (buffer) await buffer.flushChanges();
          if (!this.effects) throw new Error('Action effects require a configured dispatcher');
          await this.effects.enqueue(client, access, model, actionName, requestId, pendingEffects);
        }
      }
      signal.throwIfAborted(); if (!hotPrior) await access.refresh(client); await beforeCommit?.(client);
      return result;
    });
    if (!action.function) return commit();
    // Function preparation can perform authorized source reads. Check business
    // admission before invoking it, and recheck under the eventual write lock.
    const checkedSubmission =
      action.submissionCriteria.length > 0
      || Object.keys(action.objectParameters).length > 0
      || Object.keys(action.objectListParameters ?? {}).length > 0;
    if (checkedSubmission) {
      if (hints?.modelFresh && !model.evaluation) {
        this.assertCurrentRuntime(model);
        const checkRow = (await this.db.query<{ digest: string | null; active_release: string | null }>(
          `SELECT a.digest,
             (SELECT release FROM ${this.db.schema}.ontology WHERE id=$3) AS active_release
           FROM (VALUES (1)) AS _
           LEFT JOIN ${this.db.schema}.${journal} a
             ON a.owner=$1 AND a.request_id=$2${model.scenario ? ' AND a.scenario_id=$4' : ''}`,
          [principal.owner, requestId, model.document.id, ...(model.scenario ? [model.scenario] : [])],
          suppliedClient ?? scenarioEvaluation?.client ?? this.db.pool,
        )).rows[0];
        if (checkRow?.active_release !== model.release) throw new Conflict('Historical and prepared Actions are read-only');
        if (checkRow?.digest != null) {
          if (checkRow.digest !== fingerprint) throw new Conflict('Request ID already used with different action input');
          return commit();
        }
      } else {
        const prior = await priorResult();
        if (prior.rows[0]) {
          if (prior.rows[0].digest !== fingerprint) throw new Conflict('Request ID already used with different action input');
          return commit();
        }
      }
      await transaction(async client => {
        if (!scenarioEvaluation) await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
        await access.refresh(client);
        await this.checkInput(new Objects(this.db, model, access, client), actionName, input, signal, scenarioEvaluation);
      });
    } else {
      // Combine the prior-receipt lookup with security_epoch and active publication release so a
      // revocation or replacement publication committed during Access.load() / requireActive() is
      // observed with zero intervening I/O before Functions.invoke().
      const prior = (await this.db.query<{ digest: string | null; result: unknown; security_epoch: string | null; active_release: string | null }>(
        `SELECT a.digest, a.result,
           (SELECT epoch::text FROM ${this.db.schema}.security_epoch WHERE singleton=true) AS security_epoch,
           (SELECT release FROM ${this.db.schema}.ontology WHERE id=$3) AS active_release
         FROM (VALUES (1)) AS _
         LEFT JOIN ${this.db.schema}.${journal} a
           ON a.owner=$1 AND a.request_id=$2${model.scenario ? ' AND a.scenario_id=$4' : ''}`,
        [principal.owner, requestId, model.document.id, ...(model.scenario ? [model.scenario] : [])],
        scenarioEvaluation?.client ?? this.db.pool,
      )).rows[0];
      if (!model.evaluation && prior?.active_release !== model.release) {
        throw new Conflict('Historical and prepared Actions are read-only');
      }
      if (prior?.digest != null) {
        if (prior.digest !== fingerprint) throw new Conflict('Request ID already used with different action input');
        return commit();
      }
      await access.refreshAtEpoch(prior?.security_epoch ?? undefined, scenarioEvaluation?.client);
    }
    let staged: { result: ObjectRef; write: (objects: Objects) => Promise<void | ObjectRef> } | undefined;
    const result = await this.functions.invoke(model, action.function, input, {
      principal, objects: new Objects(this.db, model, access, scenarioEvaluation?.client), signal, scenarioEvaluation, operationId: requestId, taskId: execution?.task.id, execution,
      directAction: !beforeCommit && !execution,
      validateScenarioAction: validateAction,
      assertCurrent: async (client = scenarioEvaluation?.client ?? this.db.pool) => { signal.throwIfAborted(); await access.refresh(client); await beforeCommit?.(client); },
      assertDispatch: async client => {
        if (model.scenario) throw new Conflict('External dispatch requires a formal Action');
        const objects = new Objects(this.db, model, access, client);
        await beforeCommit?.(client);
        await objects.lockWrites();
        await access.refresh(client);
        await this.checkInput(objects, actionName, input, signal);
        if (action.reservation) await new ResourceReservations(this.db).forAction(objects,actionName,input,requestId,'dispatch');
      },
      deferEffect: effect => {
        if (model.scenario) throw new Conflict('External effects require a formal Action');
        if (!this.effects) throw new Conflict('Action effects require a configured dispatcher');
        if (declaredEffects.length >= 20 || declaredEffects.some(item => item.name === effect.name)) {
          throw new Conflict('Action effect intents require distinct names and a bounded count');
        }
        this.effects.check([effect.handler]);
        declaredEffects.push(structuredClone(effect));
      },
      edit: (result, write) => {
        if (staged) throw new Error('An edit Function stages one Action');
        staged = { result: objectRefSchema.parse(result), write }; return staged.result;
      },
    }, { accessFresh: !checkedSubmission });
    if (!staged || digest(result) !== digest(staged.result)) throw new Error('Edit Function did not return its staged Action result');
    const edits = staged;
    return commit(async objects => (await edits.write(objects)) ?? edits.result);
  }
  /** Complete an MCP invocation, with a durable pause only for task execution. */
  async complete(access: Access, model: PublishedOntology, selected: { action: string; input: Record<string, unknown> },
    requestId: string, read: ActionResultRead | undefined, execution: TaskExecution | undefined, signal: AbortSignal,
    options: {
      allowPause?: boolean; applied?: (reference: ObjectRef) => void; authorize?: (client: Sql) => Promise<void>;
      accessFresh?: boolean; modelFresh?: boolean; verifyReadAccess?: boolean;
    } = {},
  ) {
    if (read) {
      access.function(model, read.function);
      const definition = model.functions.get(read.function);
      if (!definition || definition.edits || !Object.hasOwn(definition.parameters.properties ?? {}, read.resultParameter))
        throw new Conflict('Action completion requires a declared result parameter on a read Function');
      if (definition.source) access.source(model, definition.source);
    }
    const guard = execution || options.authorize ? async (client: Sql) => {
      signal.throwIfAborted();
      if (execution) await execution.tasks.current(execution.task, client, true);
      await options.authorize?.(client);
    } : undefined;
    let accessFresh = Boolean(options.accessFresh);
    let modelFresh = Boolean(options.modelFresh);
    let reference: ObjectRef;
    try {
      const action = execution && !model.scenario ? model.actions.get(selected.action) : undefined;
      const webhooks = action?.effects?.flatMap(effect => 'webhook' in effect ? [effect.webhook] : []) ?? [];
      if (execution && action && webhooks.length) {
        if (!accessFresh) await access.refresh();
        access.action(model, selected.action);
        if (!modelFresh) await this.requireActive(model);
        for (const webhook of webhooks) access.dispatchSource(model, webhook.source);
        const input = validator(action.parameters).parse(selected.input) as Record<string, unknown>;
        const proof = webhookApprovalDigest(model, selected.action, requestId, input);
        const response = await new PARequests(execution.tasks).requestActionInput(execution.task, requestId, proof,
          webhookApprovalCapability, 'authorization', { action: selected.action, requestId, input, digest: proof },
          { type: 'object', properties: { approved: { type: 'boolean' }, digest: { const: proof } },
            required: ['approved', 'digest'], additionalProperties: false }) as { approved: boolean };
        if (!response.approved) throw new PermissionDenied('The original Action webhook was declined');
        accessFresh = false;
        modelFresh = false;
      }
      reference = await this.apply(access, model, selected.action, selected.input, requestId, guard, execution, signal,
        undefined, undefined, { accessFresh, modelFresh });
    } catch (error) {
      if (!execution || !options.allowPause || model.scenario) throw error;
      if (error instanceof ActionInputRequired) {
        const permissions = error.wait.pending?.capability === webhookApprovalCapability ? access.requirements() : error.permissions;
        throw new Clarification(error.message, error.choices, permissions,
          { ...selected, requestId, read, ...error.wait });
      }
      throw error;
    }
    options.applied?.(reference);
    if (!read) return reference;
    const deferReadRefresh = !model.scenario || Boolean(options.verifyReadAccess);
    const result = await timeOperation('result_read', () => this.functions.invoke(model, read.function, { ...read.input, [read.resultParameter]: reference }, {
      principal: access.principal, objects: new Objects(this.db, model, access), signal, taskId: execution?.task.id, execution,
    }, { deferPostRefresh: deferReadRefresh }), read.function);
    signal.throwIfAborted();
    if (model.scenario) {
      if (execution) await execution.tasks.current(execution.task);
      if (options.verifyReadAccess) {
        const requirements = access.dataRequirements();
        const ontologies = [...new Set(requirements.map(requirement => requirement.ontology))];
        await access.refresh(undefined, ontologies.length ? ontologies : undefined);
        if (!await access.checkReturnRequirements(requirements)) throw new PermissionDenied('Result permissions changed');
      }
    } else if (guard || this.db.ownerIsolation) {
      await this.db.transaction(async client => {
        await guard?.(client);
        await access.refresh(client);
        await appendTrace(this.db, {
          owner: access.principal.owner, release: model.release, projection: model.projection,
          taskId: execution?.task.id, requestId,
        }, { kind: 'action-read', function: read.function }, client, access.requirements());
        signal.throwIfAborted();
      });
      if (options.verifyReadAccess) {
        const requirements = access.dataRequirements();
        const ontologies = [...new Set(requirements.map(requirement => requirement.ontology))];
        await access.refresh(undefined, ontologies.length ? ontologies : undefined);
        if (!await access.checkReturnRequirements(requirements)) throw new PermissionDenied('Result permissions changed');
      }
    } else {
      await appendTrace(this.db, {
        owner: access.principal.owner, release: model.release, projection: model.projection,
        taskId: execution?.task.id, requestId,
      }, { kind: 'action-read', function: read.function }, undefined, access.requirements());
      const requirements = access.dataRequirements();
      const ontologies = [...new Set(requirements.map(requirement => requirement.ontology))];
      await access.refresh(undefined, ontologies.length ? ontologies : undefined);
      if (options.verifyReadAccess && !await access.checkReturnRequirements(requirements)) {
        throw new PermissionDenied('Result permissions changed');
      }
      signal.throwIfAborted();
    }
    return result;
  }

  async resume(access: Access, model: PublishedOntology, execution: TaskExecution, signal: AbortSignal) {
    const { task, tasks } = execution;
    await tasks.current(task);
    const pending = actionContinuationSchema.parse(task.input.placeContinuation);
    await assertActionConfirmed(this.db, model, task, pending);
    return this.complete(access, model, { action: pending.action, input: pending.input },
      pending.requestId, pending.read, execution, signal, { allowPause: true });
  }

  async undo(access:Access,model:PublishedOntology,originalRequestId:string,requestId:string){
    if(model.scenario)throw new Conflict('Undo requires the live ontology');
    if(!originalRequestId||!requestId||originalRequestId===requestId)throw new Conflict('Undo needs a distinct request ID');
    return this.db.transaction(async client=>{
      await access.refresh(client);
      await this.requireActive(model, client);
      await this.lockRequest(client, model, access.principal.owner, requestId);
      const executor = { kind: 'client' as const, id: access.principal.clientId ?? access.principal.owner };
      const graph=new Objects(this.db,model,access,client,{requestId,executor});await graph.lockWrites();
      const original=(await this.db.query(`SELECT * FROM ${this.db.schema}.action_changes WHERE owner=$1 AND request_id=$2 FOR UPDATE`,[access.principal.owner,originalRequestId],client)).rows[0];
      if(!original)throw new Conflict('The original Action has no reversible edit journal');
      if(original.release!==model.release)throw new Conflict('Undo requires the original publication');
      access.action(model,original.action);
      if (model.action(original.action).rules?.some(rule => rule.op === 'reviewScenario'))
        throw new Conflict('Change a Scenario review by submitting a new revision');
      const undoCheck = (await this.db.query<{
        original_request_id: string | null;
        result: { originalRequestId: string; requestId: string; result: ObjectRef; externalEffectsReversed: boolean; pendingEffectsCanceled: number };
        used_by_action: boolean;
      }>(
        `SELECT u.original_request_id, u.result,
           EXISTS (SELECT 1 FROM ${this.db.schema}.actions a WHERE a.owner=$1 AND a.request_id=$2) AS used_by_action
         FROM (VALUES (1)) AS _
         LEFT JOIN ${this.db.schema}.action_undo_requests u ON u.owner=$1 AND u.request_id=$2`,
        [access.principal.owner, requestId],
        client,
      )).rows[0];
      if(undoCheck?.original_request_id != null){
        if(undoCheck.original_request_id!==originalRequestId)throw new Conflict('Undo request ID has different input');
        return undoCheck.result;
      }
      if(original.undone_by)throw new Conflict('The original Action was already undone');
      if(undoCheck?.used_by_action)throw new Conflict('Request ID already used by another Action');
      const effects=(await this.db.query(`SELECT id,state FROM ${this.db.schema}.action_effects WHERE owner=$1 AND request_id=$2 ORDER BY id FOR UPDATE`,[access.principal.owner,originalRequestId],client)).rows;
      if(effects.some(effect=>effect.state==='working'))throw new Conflict('An original Action effect is in flight');
      await this.db.query(`UPDATE ${this.db.schema}.action_effects SET state='canceled',token=NULL,lease_until=NULL,error=NULL WHERE owner=$1 AND request_id=$2 AND state='pending'`,[access.principal.owner,originalRequestId],client);
      await new ResourceReservations(this.db).undo(graph,originalRequestId);
      await compensate(graph,original.objects as ObjectChange[],original.links as LinkChange[]);
      const result={originalRequestId,requestId,result:original.result,externalEffectsReversed:false,pendingEffectsCanceled:effects.filter(effect=>effect.state==='pending').length};
      await this.db.query(
        `WITH ins_action AS (
           INSERT INTO ${this.db.schema}.actions(owner,request_id,digest,action,release,result,executor_kind,executor_id)
           VALUES($1,$2,$3,$4,$5,$6,$7,$8)
         ), ins_undo AS (
           INSERT INTO ${this.db.schema}.action_undo_requests(owner,request_id,original_request_id,result)
           VALUES($1,$2,$9,$10)
         )
         UPDATE ${this.db.schema}.action_changes SET undone_by=$2 WHERE owner=$1 AND request_id=$9`,
        [
          access.principal.owner,
          requestId,
          digest({ undo: originalRequestId, release: model.release }),
          original.action,
          model.release,
          original.result,
          executor.kind,
          executor.id,
          originalRequestId,
          result,
        ],
        client,
      );
      await access.refresh(client);
      return result;
    });
  }
}

export const executeInterfaceActionSchema = z
  .strictObject({
    interface: ontologyName,
    action: ontologyName,
    object: objectRefSchema.optional(),
    objects: z.array(objectRefSchema).min(1).max(200).optional(),
    set: setExpressionSchema.optional(),
    maxObjects: z.number().int().min(1).max(200).default(100),
    parameters: z.record(z.string(), z.unknown()).default({}),
    requestId: z.string().min(1).max(116),
    scenarioId: z.uuid().optional(),
  })
  .refine(
    value => Number(Boolean(value.object)) + Number(Boolean(value.objects)) + Number(Boolean(value.set)) === 1,
    'Select exactly one target selector: object, objects, or set',
  );
