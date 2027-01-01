import { z } from 'zod';
import { Conflict, NotFound, PermissionDenied, digest, type Principal } from '../core/identity.js';
import {
  decisionApprovalInputSchema,
  decisionAssessmentSchema,
  decisionJudgmentSchema,
  decisionLessonRefSchema,
  decisionMatchResultSchema,
  decisionOutcomeObservationInterfaceName,
  decisionOutcomeSchema,
  decisionRecordInterfaceName,
  type DecisionPolicy,
} from '../ontology/decision-definition.js';
import { objectRefSchema, type ObjectData, type ObjectRef } from '../ontology/schema.js';
import { Access, type ScopedPrincipal } from './access.js';
import type { Database, Sql } from './database.js';
import { isPrivateOwner } from './organizations.js';
import type { Functions } from './functions.js';
import { type PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { ObservationInterests } from './observation-interests.js';
import type { ScenarioDecisionContext, ScenarioDecisionSupport } from './scenarios.js';

/**
 * P3: Declarative Generic Decision Closed-Loop Engine (Palantir Action Log + Ontology Scenario).
 *
 * Any domain that declares a `decisionPolicy` over Object Types implementing `DecisionRecord`
 * and `DecisionOutcomeObservation` automatically gets:
 * 1. `inspect`: pre-approval recall of prior verified lessons with live row/cell/link/source
 *    permission checks and observation revision + digest tamper detection.
 * 2. `capture`: atomic creation of the DecisionRecord + links + optional P2 ObservationInterest
 *    inside the Scenario approval transaction.
 * 3. `validateApproval`: merge-time re-verification that any adopted prior lesson is still
 *    readable, unrevoked, and untampered.
 * 4. `markReadyForReview` & `confirmOutcome`: platform services for closing the feedback loop
 *    once an independent observation arrives (from Indexing, P1 Webhook, or read-only check).
 */

const denied = (error: unknown) => error instanceof PermissionDenied || error instanceof NotFound;

export const confirmDecisionOutcomeSchema = z.strictObject({
  decision: objectRefSchema,
  revision: z.number().int().positive(),
  observation: objectRefSchema,
  assessment: decisionAssessmentSchema,
  lesson: z.string().trim().min(1).max(1000),
  appliesWhen: z.string().trim().min(1).max(1000),
});

export const markDecisionReadySchema = z.strictObject({
  decision: objectRefSchema,
  revision: z.number().int().positive(),
  observation: objectRefSchema,
});

export interface VerifiedDecisionLesson {
  decision: ObjectRef;
  version: string;
  decisionKind?: string;
  date?: string;
  judgment: z.output<typeof decisionJudgmentSchema>;
  outcome: z.output<typeof decisionOutcomeSchema>;
  assessment: z.output<typeof decisionAssessmentSchema>;
  lesson: string;
  appliesWhen: string;
}

export interface GenericDecisionMemory {
  policy: string;
  decisionType: string;
  matchKey: string;
  prior: VerifiedDecisionLesson[];
  context: Record<string, unknown>;
}

/** Shared cross-account review visibility check: the invited reviewer must see the row and every shown field. */
export function assertDecisionEvidenceVisible(graph: Objects, reviewer: Access, item: ObjectData, fields: readonly string[]) {
  reviewer.readRow(graph.model, item.ref.type, item.properties);
  if (fields.some(field => item.properties[field] == null || !reviewer.cell(graph.model, item.ref.type, field, item.properties))) {
    throw new PermissionDenied('Decision evidence requires visible properties');
  }
}

// An evaluator may pin the original business rows, independently of the observation
// that reported them. Never re-run an evaluator (which may use external services) on recall.
const evidenceRefs = z.array(z.strictObject({
  ref: objectRefSchema, revision: z.number().int().positive().safe(),
})).min(1).max(16);

function requireVisibleRecord(graph: Objects, reviewer: Access, item: ObjectData) {
  for (const access of new Set([graph.access, reviewer])) {
    access.readRow(graph.model, item.ref.type, item.properties);
    for (const [field, property] of Object.entries(graph.model.object(item.ref.type).properties)) {
      if ((!property.derived || Object.hasOwn(item.properties, field)) && !access.cell(graph.model, item.ref.type, field, item.properties)) {
        throw new PermissionDenied('Decision evidence requires visible properties');
      }
    }
  }
}

// Deleting and re-creating a source can reset its revision. Pin the actual content
// read under both principals' permissions, independently of evaluator-supplied metrics.
async function sourceEvidenceDigest(graph: Objects, reviewer: Access, evidence: unknown) {
  const refs = evidenceRefs.safeParse(evidence);
  if (!refs.success || refs.data.some(({ ref }) => !graph.model.objects.has(ref.type))) return undefined;
  const key = (ref: ObjectRef) => JSON.stringify([ref.type, ref.id]);
  const expected = new Map(refs.data.map(({ ref, revision }) => [key(ref), revision]));
  if (expected.size !== refs.data.length) return undefined;
  const rows = await graph.withAllowedScopes([graph.owner]).readBatch(refs.data.map(entry => entry.ref));
  if (rows.length !== refs.data.length) return undefined;
  const contents: Record<string, unknown> = {};
  for (const row of rows) {
    requireVisibleRecord(graph, reviewer, row);
    const id = key(row.ref);
    if (expected.get(id) !== row.revision) return undefined;
    contents[id] = [row.revision, row.properties];
  }
  return digest(contents);
}

function mappedProp(model: PublishedOntology, type: string, iface: string, alias: string): string | undefined {
  return model.object(type).interfaces[iface]?.properties[alias];
}

function requiredMappedProp(model: PublishedOntology, type: string, iface: string, alias: string): string {
  const local = mappedProp(model, type, iface, alias);
  if (!local) throw new Conflict(`${type} does not map ${iface}.${alias}`);
  return local;
}

function checkObservationSource(access: Access, model: PublishedOntology, sourceName: string) {
  access.definition(model, 'datasource', sourceName, true);
  const source = model.sources.get(sourceName);
  const provider = source ? model.functions.get(source.function)?.source : undefined;
  if (provider) access.source(model, provider);
}

function decisionObjectRef(context: ScenarioDecisionContext, policy: DecisionPolicy): ObjectRef {
  return {
    type: policy.decisionType,
    id: digest([context.review.id, context.review.revision, context.review.snapshot, context.reviewer.principal.owner, policy.apiName]),
  };
}

interface MatchedPolicy {
  policy: DecisionPolicy;
  graph: Objects;
  matchKey: string;
  name: string;
  date?: string;
  verifyBy?: string;
  evidence: 'live_readonly' | 'provider_webhook' | 'pa_reported' | 'synthetic';
  extraLinks: { type: string; to: ObjectRef }[];
  extraProperties: Record<string, unknown>;
  context: Record<string, unknown>;
}

export class DecisionLoopEngine implements ScenarioDecisionSupport<Record<string, unknown>, GenericDecisionMemory> {
  private readonly interests: ObservationInterests;
  constructor(private readonly db: Database, private readonly functions: Functions) {
    this.interests = new ObservationInterests(db);
  }

  parseDecision(input: Record<string, unknown>) {
    return decisionApprovalInputSchema.parse(input);
  }

  private async matchPolicy(context: ScenarioDecisionContext): Promise<MatchedPolicy | undefined> {
    const { model, owner, reviewer, client, review } = context;
    if (!model.decisionPolicies.size) return undefined;
    const principal: ScopedPrincipal = { owner: context.scenarioOwner ?? owner, actorOwner: owner, clientId: context.authorClientId, scopes: [] };
    const author = principal.owner === owner && reviewer.principal.owner === owner && context.authorClientId === reviewer.principal.clientId
      ? reviewer
      : await Access.load(this.db, principal, client);
    const graph = new Objects(this.db, model, author, client);
    for (const policy of model.decisionPolicies.values()) {
      if (policy.sandboxOnly && !this.db.sandboxEnabled) continue;
      if (!model.objects.has(policy.decisionType)) continue;
      try {
        reviewer.read(model, policy.decisionType);
        reviewer.function(model, policy.matchFunction);
        author.read(model, policy.decisionType);
        author.function(model, policy.matchFunction);
        const raw = await this.functions.invoke(
          model,
          policy.matchFunction,
          {
            policy: policy.apiName,
            owner,
            reviewer: reviewer.principal.owner,
            review: {
              id: review.id,
              revision: review.revision,
              snapshot: review.snapshot,
              objects: review.objects,
              links: review.links,
            },
          },
          {
            principal: author.principal,
            objects: graph,
            signal: AbortSignal.timeout(10_000),
          },
        );
        const match = decisionMatchResultSchema.parse(raw);
        if (!match.matched || !match.matchKey) continue;
        for (const extra of match.extraLinks) {
          reviewer.read(model, extra.to.type);
        }
        return {
          policy,
          graph,
          matchKey: match.matchKey,
          name: match.name ?? `${policy.apiName} ${match.date ?? review.id.slice(0, 8)}`,
          date: match.date,
          verifyBy: match.verifyBy,
          evidence: match.evidence,
          extraLinks: match.extraLinks,
          extraProperties: match.extraProperties,
          context: match.context,
        };
      } catch (error) {
        if (!denied(error)) throw error;
      }
    }
    return undefined;
  }

  private async verifyPriorLesson(
    graph: Objects,
    reviewer: Access,
    policy: DecisionPolicy,
    item: ObjectData,
  ): Promise<VerifiedDecisionLesson | undefined> {
    const model = graph.model;
    const outcomeField = mappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'outcome');
    const judgmentField = requiredMappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'judgment');
    const dateField = mappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'date');
    const kindField = mappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'decisionKind');
    if (!outcomeField || item.properties[outcomeField] == null) return undefined;
    try {
      const checkFields = [
        judgmentField,
        outcomeField,
        ...(dateField && item.properties[dateField] != null ? [dateField] : []),
        ...(kindField && item.properties[kindField] != null ? [kindField] : []),
      ];
      assertDecisionEvidenceVisible(graph, reviewer, item, checkFields);
      const outcome = decisionOutcomeSchema.parse(item.properties[outcomeField]);
      const judgment = decisionJudgmentSchema.parse(item.properties[judgmentField]);
      const obsNav = model.navigation(policy.decisionType, policy.observationLink);
      reviewer.definition(model, 'link', obsNav.link);
      const [observation] = await graph.follow(item.ref, policy.observationLink);
      if (!observation || observation.revision !== outcome.observationRevision) return undefined;
      if (policy.observationSource) {
        checkObservationSource(reviewer, model, policy.observationSource);
        checkObservationSource(graph.access, model, policy.observationSource);
      }
      requireVisibleRecord(graph, reviewer, observation);
      if (digest(observation.properties) !== outcome.observationDigest) return undefined;
      // A plain observation metric cannot opt into source binding. Keep validating
      // an engine-stamped outcome even if its evaluator is later removed.
      if (Object.hasOwn(outcome, 'evidenceDigest') ||
          (policy.evaluateOutcomeFunction && outcome.actualMetrics && Object.hasOwn(outcome.actualMetrics, 'evidenceRefs'))) {
        if (policy.evaluateOutcomeFunction) {
          reviewer.function(model, policy.evaluateOutcomeFunction);
          graph.access.function(model, policy.evaluateOutcomeFunction);
        }
        const currentDigest = await sourceEvidenceDigest(graph, reviewer, outcome.actualMetrics?.evidenceRefs);
        if (!currentDigest || currentDigest !== outcome.evidenceDigest) return undefined;
      }
      return {
        decision: item.ref,
        version: digest(outcome),
        ...(kindField && typeof item.properties[kindField] === 'string' ? { decisionKind: item.properties[kindField] as string } : {}),
        ...(dateField && typeof item.properties[dateField] === 'string' ? { date: item.properties[dateField] as string } : {}),
        judgment,
        outcome,
        assessment: outcome.assessment,
        lesson: outcome.lesson,
        appliesWhen: outcome.appliesWhen,
      };
    } catch (error) {
      if (!denied(error)) throw error;
      return undefined;
    }
  }

  private async adoptedLessonIsCurrent(
    matched: MatchedPolicy,
    reviewer: Access,
    reference: z.output<typeof decisionLessonRefSchema>,
  ): Promise<boolean> {
    const { policy, graph, matchKey, date } = matched;
    if (reference.decision.type !== policy.decisionType) return false;
    try {
      const decision = await graph.read(reference.decision);
      const matchKeyField = requiredMappedProp(graph.model, policy.decisionType, decisionRecordInterfaceName, 'matchKey');
      const reviewerField = requiredMappedProp(graph.model, policy.decisionType, decisionRecordInterfaceName, 'reviewer');
      const dateField = mappedProp(graph.model, policy.decisionType, decisionRecordInterfaceName, 'date');
      const requiredFields = [matchKeyField, reviewerField, ...(date && dateField ? [dateField] : [])];
      assertDecisionEvidenceVisible(graph, reviewer, decision, requiredFields);
      if (decision.properties[matchKeyField] !== matchKey) return false;
      if (decision.properties[reviewerField] !== reviewer.principal.owner) return false;
      if (date && dateField && String(decision.properties[dateField]) >= date) return false;
      const lesson = await this.verifyPriorLesson(graph, reviewer, policy, decision);
      return Boolean(lesson && lesson.assessment !== 'insufficient' && lesson.version === reference.version);
    } catch (error) {
      if (denied(error)) return false;
      throw error;
    }
  }

  async hasMatchingPolicy(context: ScenarioDecisionContext): Promise<boolean> {
    return Boolean(await this.matchPolicy(context));
  }

  async inspect(context: ScenarioDecisionContext): Promise<GenericDecisionMemory | undefined> {
    try {
      const matched = await this.matchPolicy(context);
      if (!matched) return undefined;
      const { policy, graph, matchKey, date } = matched;
      const matchKeyField = requiredMappedProp(graph.model, policy.decisionType, decisionRecordInterfaceName, 'matchKey');
      const reviewerField = requiredMappedProp(graph.model, policy.decisionType, decisionRecordInterfaceName, 'reviewer');
      const dateField = mappedProp(graph.model, policy.decisionType, decisionRecordInterfaceName, 'date');
      const approvedAtField = requiredMappedProp(graph.model, policy.decisionType, decisionRecordInterfaceName, 'approvedAt');
      const candidates = await graph.query({
        type: policy.decisionType,
        where: { [matchKeyField]: matchKey, [reviewerField]: context.reviewer.principal.owner },
        ...(date && dateField ? { filter: { op: 'lt' as const, property: dateField, value: date } } : {}),
        orderBy: [{ property: date && dateField ? dateField : approvedAtField, direction: 'desc' }],
        limit: Math.max(20, policy.maxPriorLessons * 4),
      });
      const prior: VerifiedDecisionLesson[] = [];
      for (const item of candidates.items) {
        const lesson = await this.verifyPriorLesson(graph, context.reviewer, policy, item);
        if (lesson) prior.push(lesson);
        if (prior.length === policy.maxPriorLessons) break;
      }
      await graph.access.refresh(context.client);
      return {
        policy: policy.apiName,
        decisionType: policy.decisionType,
        matchKey,
        prior,
        context: matched.context,
      };
    } catch (error) {
      if (!denied(error)) throw error;
      return undefined;
    }
  }

  async capture(context: ScenarioDecisionContext, raw: Record<string, unknown>, approvedAt?: Date): Promise<void> {
    const matched = await this.matchPolicy(context);
    if (!matched) throw new Conflict('No published DecisionPolicy matches this Scenario review');
    const parsed = this.parseDecision(raw);
    const { adoptedLesson, ...judgment } = parsed;
    const { policy, graph, matchKey, name, date, extraLinks, extraProperties } = matched;
    if (adoptedLesson && !(await this.adoptedLessonIsCurrent(matched, context.reviewer, adoptedLesson))) {
      throw new Conflict('The adopted decision lesson is no longer applicable or verified');
    }
    const model = graph.model;
    const decisionRef = decisionObjectRef(context, policy);
    const judgmentField = requiredMappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'judgment');
    const adoptedField = mappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'adoptedLesson');
    const recorded = {
      [judgmentField]: judgment,
      ...(adoptedLesson && adoptedField ? { [adoptedField]: adoptedLesson } : {}),
    };
    if (!approvedAt) {
      const existing = await graph.read(decisionRef).catch(error => {
        if (!(error instanceof NotFound)) throw error;
      });
      const prior = {
        [judgmentField]: existing?.properties[judgmentField],
        ...(adoptedField ? { [adoptedField]: existing?.properties[adoptedField] } : {}),
      };
      if (digest(prior) !== digest(recorded)) {
        throw new Conflict('The decision must match the reason captured at the original approval');
      }
      return;
    }
    const verifyBy = matched.verifyBy ?? new Date(approvedAt.getTime() + policy.verifyWindowSeconds * 1000).toISOString();
    const writer = new Objects(this.db, model, graph.access, context.client, {
      executor: { kind: 'client', id: context.reviewer.principal.owner },
    });
    const setProp = (target: Record<string, unknown>, alias: string, value: unknown) => {
      const local = mappedProp(model, policy.decisionType, decisionRecordInterfaceName, alias);
      if (local && value !== undefined) target[local] = value;
    };
    const properties: Record<string, unknown> = { ...extraProperties };
    setProp(properties, 'id', decisionRef.id);
    setProp(properties, 'name', name);
    setProp(properties, 'decisionKind', policy.apiName);
    setProp(properties, 'matchKey', matchKey);
    if (date) setProp(properties, 'date', date);
    setProp(properties, 'release', model.release);
    setProp(properties, 'scenarioId', context.review.id);
    setProp(properties, 'scenarioRevision', context.review.revision);
    setProp(properties, 'snapshot', context.review.snapshot);
    setProp(properties, 'reviewer', context.reviewer.principal.owner);
    setProp(properties, 'approvedAt', approvedAt.toISOString());
    setProp(properties, 'verifyBy', verifyBy);
    setProp(properties, 'state', 'pending_observation');
    Object.assign(properties, recorded);

    await writer.create(decisionRef, properties);
    if (context.scenarioOwner === context.owner && isPrivateOwner(context.owner) && context.owner !== context.reviewer.actorOwner) {
      // This is the only routing key for cross-owner confirmation. The caller never supplies an owner.
      const bound = await this.db.query(
        `UPDATE ${this.db.schema}.scenario_approvals SET decision_id=$6,decision_verify_by=$7
         WHERE owner=$1 AND scenario_id=$2 AND revision=$3 AND reviewer=$4 AND snapshot=$5 AND decision='approved'`,
        [context.owner, context.review.id, context.review.revision, context.reviewer.actorOwner, context.review.snapshot,
          decisionRef.id, policy.evaluateOutcomeFunction ? verifyBy : null],
        context.client,
      );
      if (bound.rowCount !== 1) throw new Conflict('Decision requires a matching Scenario approval');
    }
    const linksToCreate: { type: string; from: ObjectRef; to: ObjectRef }[] = [];
    for (const extra of extraLinks) {
      linksToCreate.push({ type: extra.type, from: decisionRef, to: extra.to });
    }
    if (adoptedLesson && policy.adoptedFromLink) {
      const nav = model.navigation(policy.decisionType, policy.adoptedFromLink);
      linksToCreate.push(nav.forward
        ? { type: nav.link, from: decisionRef, to: adoptedLesson.decision }
        : { type: nav.link, from: adoptedLesson.decision, to: decisionRef });
    }
    if (linksToCreate.length) await writer.linkBatch(linksToCreate);

    if (policy.autoObserve) {
      await this.interests.startWithGraph(
        writer,
        {
          requestId: 'decision-observe:' + decisionRef.id,
          object: decisionRef,
          deadline: verifyBy,
          phases: [
            {
              name: 'await-decision-outcome',
              process: policy.autoObserve.process,
              wait: { maxSilenceSeconds: policy.autoObserve.maxSilenceSeconds },
              complete: policy.autoObserve.complete,
              stop: policy.autoObserve.stop,
            },
          ],
        },
        { scopes: ['ontology:read', 'ontology:write'] },
      );
    }
    await graph.access.refresh(context.client);
  }

  async validateApproval(context: ScenarioDecisionContext): Promise<boolean> {
    const { model, owner, client, reviewer } = context;
    for (const policy of model.decisionPolicies.values()) {
      const adoptedField = mappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'adoptedLesson');
      if (!adoptedField) continue;
      const ref = decisionObjectRef(context, policy);
      const recorded = await this.db.query(
        `SELECT 1 FROM ${this.db.schema}.objects
          WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4 AND properties ? $5`,
        [model.projection, context.scenarioOwner ?? owner, ref.type, ref.id, adoptedField],
        client,
      );
      if (!recorded.rowCount) continue;
      const matched = await this.matchPolicy(context);
      if (!matched || matched.policy.apiName !== policy.apiName) return false;
      const source = await matched.graph.read(ref);
      const adoption = decisionLessonRefSchema.safeParse(source.properties[adoptedField]);
      if (!adoption.success || !(await this.adoptedLessonIsCurrent(matched, reviewer, adoption.data))) return false;
    }
    return true;
  }

  private policyForDecisionType(model: PublishedOntology, type: string): DecisionPolicy {
    for (const policy of model.decisionPolicies.values()) {
      if (policy.decisionType === type) return policy;
    }
    throw new NotFound(`No published DecisionPolicy manages ${type}`);
  }

  private requireDecisionMutationAccess(access: Access, model: PublishedOntology, policy: DecisionPolicy) {
    const mappedConfirmAction = model.object(policy.decisionType).interfaces[decisionRecordInterfaceName]?.actions?.confirmOutcome;
    if (mappedConfirmAction) {
      access.action(model, mappedConfirmAction.action);
    } else if (model.actions.has('ApproveScenarioReview')) {
      access.action(model, 'ApproveScenarioReview');
    } else {
      access.require(model.document.id, 'manage_definition', model.document.id);
    }
  }

  /** Transitions a pending DecisionRecord to `ready_for_review` once its matching independent observation exists. */
  async markReadyForReview(access: Access, model: PublishedOntology, raw: unknown) {
    if (model.scenario) throw new Conflict('Decision lifecycle transitions require the live Ontology');
    const input = markDecisionReadySchema.parse(raw);
    const policy = this.policyForDecisionType(model, input.decision.type);
    if (input.observation.type !== policy.observationType) throw new Conflict(`Observation must be of type ${policy.observationType}`);
    const stateField = mappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'state');
    if (!stateField) throw new Conflict(`${policy.decisionType} does not map DecisionRecord.state`);
    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async client => {
        const graph = new Objects(this.db, model, access, client, {
          executor: { kind: 'client', id: access.principal.owner },
        });
        await graph.lockWrites();
        await access.refresh(client);
        this.requireDecisionMutationAccess(access, model, policy);
        if (policy.observationSource) checkObservationSource(access, model, policy.observationSource);
        const current = await graph.read(input.decision);
        const observation = await graph.read(input.observation);
        const obsDecisionIdField = requiredMappedProp(model, policy.observationType, decisionOutcomeObservationInterfaceName, 'decisionId');
        if (observation.properties[obsDecisionIdField] !== current.ref.id) {
          throw new Conflict('Observation decisionId does not match the target DecisionRecord');
        }
        const currentState = current.properties[stateField];
        if (currentState === 'verified') throw new Conflict('Verified decisions cannot return to ready_for_review');
        if (currentState === 'ready_for_review') return current;
        await graph.edit(current.ref, input.revision, { [stateField]: 'ready_for_review' });
        return graph.read(current.ref);
      }),
    );
  }

  /** Resolve only an approval made by this private principal. An invitation alone grants nothing. */
  private async confirmInScope(
    access: Access, model: PublishedOntology, client: Sql, policy: DecisionPolicy, ref: ObjectRef,
    confirm: (graph: Objects, current: ObjectData) => Promise<ObjectData>,
  ) {
    const reviewer = access.principal.owner;
    const change = { executor: { kind: 'client' as const, id: reviewer } };
    const lookup = async (lock: boolean) => (await this.db.query<{ owner: string; scenario_id: string; revision: string; snapshot: string; principal: Principal | null }>(
      `SELECT a.owner,a.scenario_id,a.revision,a.snapshot,s.principal
       FROM ${this.db.schema}.scenario_approvals a JOIN ${this.db.schema}.scenarios s ON s.id=a.scenario_id AND s.owner=a.owner
       WHERE a.decision_id=$1 AND a.reviewer=$2 AND a.reviewer_member_access=$3 AND a.decision='approved'
         AND s.release=$4 AND s.reviewers ? $2 AND s.review_status='approved' AND s.reviewed_revision=a.revision
         AND s.state='merged' AND s.revision=a.revision+1 ${lock ? 'FOR SHARE OF a, s' : ''}`,
      [ref.id, reviewer, Boolean(access.principal.memberAccess), model.release], client,
    )).rows[0];
    const binding = isPrivateOwner(reviewer) && policy.evaluateOutcomeFunction ? await lookup(false) : undefined;
    if (!binding || !isPrivateOwner(binding.owner) || binding.owner === reviewer) {
      const graph = new Objects(this.db, model, access, client, change);
      await graph.lockWrites();
      return confirm(graph, await graph.read(ref));
    }
    const { owner, principal } = binding;
    const revision = Number(binding.revision);
    if (ref.id !== digest([binding.scenario_id, revision, binding.snapshot, reviewer, policy.apiName])) {
      throw new NotFound('Decision approval unavailable');
    }
    return this.db.withTransactionOwner(client, owner, async () => {
      const author = await Access.load(this.db, {
        owner, scopes: principal?.scopes ?? [], clientId: principal?.clientId, memberAccess: principal?.memberAccess, memberAudience: principal?.memberAudience,
      }, client);
      const graph = new Objects(this.db, model, author, client, change).withAllowedScopes([owner]);
      await graph.lockWrites();
      // Under owner RLS, recheck and lock the original approval through the edit and link.
      const locked = await lookup(true);
      if (locked?.owner !== owner || locked.scenario_id !== binding.scenario_id ||
          locked.revision !== binding.revision || locked.snapshot !== binding.snapshot) {
        throw new NotFound('Decision approval unavailable');
      }
      await access.refresh(client);
      const current = await graph.read(ref);
      const expected = {
        scenarioId: binding.scenario_id, scenarioRevision: revision, snapshot: binding.snapshot,
        reviewer, release: model.release,
      };
      for (const [alias, value] of Object.entries(expected)) {
        const field = requiredMappedProp(model, ref.type, decisionRecordInterfaceName, alias);
        if (current.properties[field] !== value) throw new NotFound('Decision approval unavailable');
      }
      requireVisibleRecord(graph, access, current);
      author.enableObjectReadCapture();
      const result = await confirm(graph, current);
      author.assertProvenanceComplete();
      for (const row of author.capturedObjectReadsSnapshot()) {
        access.readRow(model, row.type, row.properties);
        if (row.fields.some(field => !access.cell(model, row.type, field, row.properties))) {
          throw new PermissionDenied('Decision evidence requires visible properties');
        }
      }
      requireVisibleRecord(graph, access, result);
      await author.refresh(client);
      await access.refresh(client);
      return result;
    }, { memberAccess: Boolean(principal?.memberAccess), ontology: model.document.id });
  }

  /** Records a verified retrospective outcome bound to the observation's exact revision and digest. */
  async confirmOutcome(access: Access, model: PublishedOntology, raw: unknown) {
    if (model.scenario) throw new Conflict('Confirming a decision outcome requires the live Ontology');
    const input = confirmDecisionOutcomeSchema.parse(raw);
    const policy = this.policyForDecisionType(model, input.decision.type);
    if (input.observation.type !== policy.observationType) throw new Conflict(`Observation must be of type ${policy.observationType}`);
    const outcomeField = requiredMappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'outcome');
    const stateField = mappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'state');
    const approvedAtField = requiredMappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'approvedAt');
    const verifyByField = requiredMappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'verifyBy');
    const obsDecisionIdField = requiredMappedProp(model, policy.observationType, decisionOutcomeObservationInterfaceName, 'decisionId');
    const obsObservedAtField = requiredMappedProp(model, policy.observationType, decisionOutcomeObservationInterfaceName, 'observedAt');
    const obsMetricsField = mappedProp(model, policy.observationType, decisionOutcomeObservationInterfaceName, 'metrics');

    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(client => this.confirmInScope(access, model, client, policy, input.decision, async (graph, current) => {
        const obsNav = model.navigation(policy.decisionType, policy.observationLink);
        for (const actor of new Set([access, graph.access])) {
          await actor.refresh(client);
          this.requireDecisionMutationAccess(actor, model, policy);
          if (policy.evaluateOutcomeFunction) actor.function(model, policy.evaluateOutcomeFunction);
          if (policy.observationSource) checkObservationSource(actor, model, policy.observationSource);
          actor.definition(model, 'link', obsNav.link);
        }
        const observation = await graph.read(input.observation);
        requireVisibleRecord(graph, access, observation);
        if (current.properties[outcomeField] != null) throw new Conflict('This decision outcome is already verified');
        if (graph.access !== access && stateField && current.properties[stateField] !== 'ready_for_review') {
          throw new Conflict('Decision is not ready for review');
        }
        if (observation.properties[obsDecisionIdField] !== current.ref.id) {
          throw new Conflict('Observation decisionId does not match the DecisionRecord');
        }
        const observedAt = Date.parse(String(observation.properties[obsObservedAtField]));
        const approvedAt = Date.parse(String(current.properties[approvedAtField]));
        const verifyBy = Date.parse(String(current.properties[verifyByField]));
        if (
          !Number.isFinite(observedAt)
          || !Number.isFinite(approvedAt)
          || !Number.isFinite(verifyBy)
          || observedAt < approvedAt
          || observedAt > verifyBy
        ) {
          throw new Conflict('Independent observation falls outside the approved decision verification window');
        }

        let actualMetrics: Record<string, unknown> | undefined =
          obsMetricsField && observation.properties[obsMetricsField] && typeof observation.properties[obsMetricsField] === 'object'
            ? (observation.properties[obsMetricsField] as Record<string, unknown>)
            : undefined;
        if (policy.evaluateOutcomeFunction) {
          const evaluated = await this.functions.invoke(
            model,
            policy.evaluateOutcomeFunction,
            { decision: current.properties, observation: observation.properties },
            { principal: access.principal, objects: graph, signal: AbortSignal.timeout(10_000) },
          );
          if (evaluated && typeof evaluated === 'object' && !Array.isArray(evaluated)) {
            actualMetrics = evaluated as Record<string, unknown>;
          } else if (actualMetrics && Object.hasOwn(actualMetrics, 'evidenceRefs')) {
            throw new Conflict('Only the evaluator can supply source evidence');
          }
        }

        let evidenceDigest: string | undefined;
        if (policy.evaluateOutcomeFunction && actualMetrics && Object.hasOwn(actualMetrics, 'evidenceRefs')) {
          const reviewerField = requiredMappedProp(model, policy.decisionType, decisionRecordInterfaceName, 'reviewer');
          if (isPrivateOwner(graph.owner)) {
            // A local edit of DecisionRecord.reviewer cannot override an independent approval.
            const delegated = graph.access === access && (await this.db.query(
              `SELECT 1 FROM ${this.db.schema}.scenario_approvals WHERE decision_id=$1 AND owner=$2 AND reviewer<>$2`,
              [current.ref.id, graph.owner], client,
            )).rowCount;
            if (delegated || current.properties[reviewerField] !== access.actorOwner) {
              throw new PermissionDenied('Only the approving reviewer can confirm source-bound outcomes');
            }
          }
          evidenceDigest = await sourceEvidenceDigest(graph, access, actualMetrics.evidenceRefs);
          if (!evidenceDigest) throw new Conflict('Decision source evidence is no longer current');
        } else if (graph.access !== access) {
          throw new PermissionDenied('Cross-owner confirmation requires source evidence');
        }
        const outcome = decisionOutcomeSchema.parse({
          assessment: input.assessment,
          lesson: input.lesson,
          appliesWhen: input.appliesWhen,
          ...(actualMetrics ? { actualMetrics } : {}),
          ...(evidenceDigest ? { evidenceDigest } : {}),
          observationRevision: observation.revision,
          observationDigest: digest(observation.properties),
          reviewer: access.principal.owner,
          reviewedAt: new Date().toISOString(),
        });
        const patch: Record<string, unknown> = { [outcomeField]: outcome };
        if (stateField) patch[stateField] = 'verified';
        await graph.edit(current.ref, input.revision, patch);
        await graph.link(obsNav.forward
          ? { type: obsNav.link, from: current.ref, to: observation.ref }
          : { type: obsNav.link, from: observation.ref, to: current.ref });
        await access.refresh(client);
        return graph.read(current.ref);
      })),
    );
  }
}

/**
 * Composes the declarative Foundry DecisionLoopEngine with an optional installation-specific adapter.
 * Policies declared in `model.decisionPolicies` take precedence; otherwise the fallback adapter runs.
 */
export function composeDecisionSupport(
  engine: DecisionLoopEngine,
  fallback?: ScenarioDecisionSupport<Record<string, unknown>, unknown>,
): ScenarioDecisionSupport<Record<string, unknown>, unknown> {
  return {
    parseDecision: input => z.record(z.string(), z.unknown()).parse(input),
    async inspect(context) {
      if (context.model.decisionPolicies.size) {
        const memory = await engine.inspect(context);
        if (memory) return memory;
      }
      return fallback?.inspect(context);
    },
    async capture(context, raw, approvedAt) {
      if (context.model.decisionPolicies.size && (await engine.hasMatchingPolicy(context))) {
        return engine.capture(context, raw, approvedAt);
      }
      if (fallback) {
        if (!fallback.parseDecision) throw new Conflict('The installation must validate its review decision before capture');
        return fallback.capture(context, fallback.parseDecision(raw), approvedAt);
      }
      throw new Conflict('Decision capture is unavailable for this review');
    },
    async validateApproval(context) {
      if (context.model.decisionPolicies.size && !(await engine.validateApproval(context))) return false;
      return fallback ? fallback.validateApproval(context) : true;
    },
  };
}
