import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import { Conflict, NotFound, PermissionDenied, digest } from '../core/identity.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { documentChunkType } from '../ontology/documents.js';
import { ontologyName, type ObjectData, type ObjectRef } from '../ontology/schema.js';
import type { Access } from './access.js';
import type { configuredWorkflowSchema } from './automation.js';
import type { PublishedOntology } from './published-ontology.js';
import type { Objects } from './objects.js';
import { lockEdits } from './scenario-store.js';
import type { GraphReceipt } from './workflow-graph-trial.js';

const key = {
  idPrefix: z.string().min(1).max(100).regex(/^[a-zA-Z0-9._:-]+$/),
  maxIdLength: z.number().int().min(1).max(200),
};
const label = z.string().min(1).max(200);
export const skipIfUnrelatedSchema = z.strictObject({
  property: ontologyName, values: z.array(label).min(1).max(32).refine(v => new Set(v).size === v.length),
  relatedType: ontologyName, ...key,
});
export const relatedAssertionSchema = z.strictObject({
  type: ontologyName, ...key, property: ontologyName, expected: label.nullable(),
});
const contractSchema = skipIfUnrelatedSchema.extend({
  ontology: ontologyName, action: ontologyName, target: ontologyName,
  assertProperty: ontologyName, from: label, to: label,
}).refine(c => c.from !== c.to && c.idPrefix.length < c.maxIdLength);
type Contract = z.output<typeof contractSchema>;
type Workflow = z.output<typeof configuredWorkflowSchema>;
type Step = Workflow['steps'][number];

// An authored graph cannot choose which absence would be meaningful for a given Action.
function contractFor(ontology: string, target: string, action: string) {
  const raw = foundryEnv('WORKFLOW_RELATED_GUARDS');
  if (!raw) return;
  const matches = z.array(contractSchema).max(100).parse(JSON.parse(raw))
    .filter(c => c.ontology === ontology && c.target === target && c.action === action);
  if (matches.length > 1) throw new Conflict('Ambiguous related workflow contract');
  return matches[0];
}

function authorize(access: Access, model: PublishedOntology, c: Contract) {
  if (processLogTarget(model, c.relatedType) || c.relatedType === documentChunkType)
    throw new Conflict('Related guards require a stored object type');
  access.readMetadata(model, c.relatedType);
  for (const [type, key] of [[c.target, c.property], [c.relatedType, c.assertProperty]] as const) {
    const fields = model.object(type).properties;
    if (!Object.hasOwn(fields, key) || fields[key]?.derived || !access.property(model, type, key))
      throw new PermissionDenied('Related workflow requires readable stored properties');
  }
}

export function authorizeRelated(access: Access, model: PublishedOntology, target: string, step: Step) {
  const contract = contractFor(model.document.id, target, step.action);
  if (!contract || !step.skipIfUnrelated) throw new Conflict('Unapproved related workflow guard');
  const bindings = Object.values(step.input);
  if (bindings.length !== 1 || !('object' in bindings[0]!))
    throw new Conflict('Related guards require a direct target binding');
  const { ontology, action, target: _, assertProperty, from, to, ...guard } = contract;
  if (digest(guard) !== digest(step.skipIfUnrelated)) throw new Conflict('Related workflow guard changed');
  authorize(access, model, contract);
  return contract;
}

export function relatedTrialContract(ontology: string, target: string, base: Workflow,
  variants: { steps: Step[] }[], cases: GraphReceipt['cases'], branch: boolean) {
  const bodies = [base, ...variants];
  const guarded = bodies.some(b => b.steps.some(s => s.skipIfUnrelated));
  const contracted = bodies.some(b => b.steps.some(s => contractFor(ontology, target, s.action)));
  if (!contracted && !guarded && !cases.some(c => c.relatedAssertion)) return;
  const action = base.steps[0]?.action;
  const contract = action && contractFor(ontology, target, action);
  if (!contract || branch || bodies.some(b => b.steps.length !== 1 || b.steps[0]!.action !== action))
    throw new Conflict('Related trials require a single contracted Action on the active release');
  for (const { relatedAssertion: a } of cases) {
    if (!a || a.type !== contract.relatedType || a.idPrefix !== contract.idPrefix ||
      a.maxIdLength !== contract.maxIdLength || a.property !== contract.assertProperty ||
      (a.expected !== null && a.expected !== contract.from && a.expected !== contract.to))
      throw new Conflict('A matching related assertion is required for every case');
  }
  return contract;
}

export async function matchesRole(graph: Objects, object: ObjectData, c: Contract) {
  if (await graph.readScopeOwner(object.ref) !== graph.owner || !Object.hasOwn(object.properties, c.property)
      || !await graph.propertyVisible(object.ref, c.property))
    throw new PermissionDenied('Related workflow target is unavailable');
  const value = object.properties[c.property];
  return typeof value === 'string' && c.values.includes(value);
}

// Probe storage before any filtered lookup. NotFound, a hidden row, an overlay tombstone or
// a truncated key never establish absence. Trials and skip commits hold the owner edit lock.
export async function relatedState(graph: Objects, object: ObjectRef, c: Contract, inspect = false) {
  authorize(graph.access, graph.model, c);
  const { db, client, model, owner } = graph;
  const id = c.idPrefix + object.id, type = c.relatedType;
  if (id.length > c.maxIdLength) throw new Conflict('Related workflow key would be truncated');
  const scopes = graph.readScopesForTypes([type]);
  if (!scopes.includes(owner) || (db.ownerIsolation && (scopes.length !== 1 || !db.readsAsOwner(owner))))
    throw new PermissionDenied('Related workflow scope is unavailable');
  if (!inspect) {
    if (client === db.pool || client === db.queryPool) throw new Conflict('Related guards require a transaction');
    db.requireExclusive(client, 'related workflow guard');
    for (const scope of scopes) if (scope !== owner) await lockEdits(db, model, scope, client);
  }
  const [row] = (await db.query<{ absent: boolean }>(`SELECT
    (NOT $6::boolean OR current_setting('eigos.owner', true) = $7)
    AND NOT EXISTS(SELECT 1 FROM ${db.schema}.objects WHERE projection=$1 AND owner=ANY($2::text[]) AND type=$3 AND id=$4)
    AND NOT EXISTS(SELECT 1 FROM ${db.schema}.scenario_objects
      WHERE scenario_id=$5 AND owner=ANY($2::text[]) AND type=$3 AND id=$4) AS absent`,
  [model.projection, scopes, type, id, model.scenario ?? null, db.ownerIsolation, owner], client)).rows;
  const ref = { type, id };
  if (row?.absent === true) return { value: null, before: digest([ref, null]), after: digest([ref, null]) };
  const related = await graph.read(ref);
  const value = related.properties[c.assertProperty];
  if (await graph.readScopeOwner(ref) !== owner || !await graph.propertyVisible(ref, c.assertProperty)
      || !Object.hasOwn(related.properties, c.assertProperty) || typeof value !== 'string')
    throw new PermissionDenied('Related workflow object is unavailable');
  return { value, before: digest([ref, related.revision, related.properties]),
    after: digest([ref, related.revision, c.assertProperty, value]) };
}

// The count of recorded steps reveals a decision. Reauthorize both sides before disclosing it.
export async function canInspectRelated(graph: Objects, ref: ObjectRef, step: Step) {
  try {
    const contract = authorizeRelated(graph.access, graph.model, ref.type, step);
    if (contract.idPrefix.length + ref.id.length <= contract.maxIdLength)
      await relatedState(graph, ref, contract, true);
    return true;
  } catch (error) {
    if (error instanceof Conflict || error instanceof PermissionDenied || error instanceof NotFound) return false;
    throw error;
  }
}

export function rejectUnverifiedGuard(ontology: string, target: string, definition: Workflow) {
  if (definition.steps.some(step => step.skipIfUnrelated || (step.when && contractFor(ontology, target, step.action))))
    throw new Conflict('Related guards require graph promotion');
}

export async function executeRelated(graph: Objects, object: ObjectData, step: Step) {
  const contract = authorizeRelated(graph.access, graph.model, object.ref.type, step);
  if (!await matchesRole(graph, object, contract) || contract.idPrefix.length + object.ref.id.length > contract.maxIdLength)
    return true;
  return (await relatedState(graph, object.ref, contract)).value !== null;
}

export async function counterexample(graph: Objects, object: ObjectData, c: Contract,
  before: string | null, after: string | null) {
  return before === c.from && after === c.to && await matchesRole(graph, object, c);
}

export function assertRelatedPromotion(receipt: GraphReceipt, base: Workflow, candidate: Workflow, variant: string) {
  const guarded = candidate.steps[0]?.skipIfUnrelated;
  const contracted = [...base.steps, ...candidate.steps].some(step =>
    contractFor(receipt.ontology, receipt.targetType, step.action));
  if (!contracted && !receipt.relatedContractDigest && !guarded && !base.steps.some(s => s.skipIfUnrelated)) return;
  if (!guarded || !receipt.relatedContractDigest || candidate.steps.length !== 1 || base.steps.length !== 1)
    throw new Conflict('A contracted Action requires related graph evidence');
  const { skipIfUnrelated, ...plain } = candidate.steps[0]!;
  if (digest(plain) !== digest(base.steps[0])) throw new Conflict('A related guard cannot change the original Action');
  const witnessed = new Set<string>();
  const savings = new Set<string>();
  for (const sample of receipt.cases) {
    const rows = receipt.cells.filter(r => r.caseName === sample.name);
    const before = rows.find(r => r.variant === 'baseline'), after = rows.find(r => r.variant === variant);
    if (!sample.relatedAssertion || !before?.passed || !after?.passed || before.actionCount !== 1 ||
        !before.relatedBeforeDigest || before.relatedBeforeDigest !== after.relatedBeforeDigest ||
        !before.relatedAfterDigest || before.relatedAfterDigest !== after.relatedAfterDigest ||
        before.resultDigest !== after.resultDigest || before.relatedCounterexample !== after.relatedCounterexample)
      throw new Conflict('Related graph results differ from the passing baseline');
    if (after.actionCount === 0 && after.skippedSteps[0] === plain.name && sample.relatedAssertion.expected === null)
      savings.add(sample.split);
    if (after.relatedCounterexample && after.actionCount === 1 && !after.skippedSteps.length) witnessed.add(sample.split);
  }
  if (witnessed.size !== 2 || savings.size !== 2)
    throw new Conflict('Related graph needs a retained transition and a proven skip in each split');
}
