import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { SolutionActivationConflict, digest } from '../core/identity.js';
import type { PublishedOntology } from './published-ontology.js';
import { ObjectSets } from './object-sets.js';
import type { Access } from './access.js';
import type { Database, Sql } from './database.js';
import type { SolutionInstallationRecord } from './solution-packages.js';

const hex = z.string().regex(/^[0-9a-f]{64}$/);
export const evaluationSuiteRef = z.strictObject({ id: z.uuid(), revision: z.number().int().positive() });
const suitePin = evaluationSuiteRef.extend({
  trialDigest: hex,
  set: evaluationSuiteRef.extend({ digest: hex }).optional(),
});
export const solutionEvaluationGuard = z.strictObject({
  evaluationPlanDigest: hex,
  evaluationPolicyDigest: hex,
  evaluationSuites: z.array(suitePin).min(1).max(8).refine(
    suites => new Set(suites.map(suite => suite.id)).size === suites.length, 'Evaluation suites must be distinct',
  ),
});
export type SolutionEvaluationGuard = z.infer<typeof solutionEvaluationGuard>;
export function readSolutionEvaluationGuard(input: Partial<SolutionEvaluationGuard>) {
  const { evaluationPlanDigest, evaluationPolicyDigest, evaluationSuites } = input;
  return evaluationPlanDigest !== undefined || evaluationPolicyDigest !== undefined || evaluationSuites !== undefined
    ? solutionEvaluationGuard.parse({ evaluationPlanDigest, evaluationPolicyDigest, evaluationSuites }) : undefined;
}

export const evaluationEvidenceIds = z.array(z.uuid()).min(1).max(8).refine(
  ids => new Set(ids).size === ids.length, 'Evaluation evidence IDs must be distinct',
);

export function staleEvidence() {
  return new SolutionActivationConflict('SOLUTION_EVALUATION_STALE', 'Solution evaluation evidence changed or expired; run the pinned trials again');
}

export function evaluationActor(access: Access) {
  const { clientId, memberAccess, memberAudience, scopes } = access.principal;
  return digest({ actor: access.actorOwner, owner: access.principal.owner, clientId, memberAccess, memberAudience,
    scopes: [...new Set(scopes)].sort(), readableScopes: [...new Set(access.readableScopes)].sort() });
}

export async function readPinnedSolutionSuite(db: Database, access: Access, ontology: string,
  suite: SolutionEvaluationGuard['evaluationSuites'][number], tx: Sql) {
  const { rows: [row] } = await db.query(
    `SELECT s.body, s.machinery_set, o.revision AS set_revision, o.expression
     FROM ${db.schema}.scenario_evaluation_suites s
     LEFT JOIN ${db.schema}.object_sets o ON o.id=s.machinery_set AND o.owner=s.owner AND o.ontology=s.ontology
     WHERE s.owner=$1 AND s.ontology=$2 AND s.id=$3 AND s.revision=$4`,
    [access.principal.owner, ontology, suite.id, suite.revision], tx,
  );
  if (!row || digest(row.body) !== suite.trialDigest || row.machinery_set !== (suite.set?.id ?? null)
    || (suite.set && (Number(row.set_revision) !== suite.set.revision || digest(row.expression) !== suite.set.digest))) {
    throw staleEvidence();
  }
  return row.body;
}

export async function solutionEvaluationMembers(db: Database, access: Access, model: PublishedOntology, set: string, tx: Sql) {
  const members = await new ObjectSets(db).members(access, model, { op: 'saved', id: set }, tx, true);
  return new Set(members.map(member => digest(member)).sort());
}

const evidenceSchema = z.strictObject({
  kind: z.literal('solution-activation-evidence-v1'),
  installationId: z.uuid(),
  bundleDigest: hex,
  baseRelease: hex,
  runtimeId: z.string(),
  actor: hex,
  guard: hex,
  basis: hex,
  report: hex,
  membership: hex.nullable(),
});
type Evidence = z.infer<typeof evidenceSchema>;

export async function recordSolutionEvidence(db: Database, installation: SolutionInstallationRecord,
  suite: z.infer<typeof evaluationSuiteRef>, evidence: Omit<Evidence, 'kind' | 'installationId' | 'bundleDigest'>, tx: Sql) {
  const id = randomUUID();
  const result: Evidence = { kind: 'solution-activation-evidence-v1', installationId: installation.id,
    bundleDigest: installation.bundleDigest!, ...evidence };
  await db.query(
    `INSERT INTO ${db.schema}.scenario_evaluation_runs
      (id,owner,ontology,suite_id,suite_revision,release,result,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,clock_timestamp())`,
    [id, installation.owner, installation.ontology, suite.id, suite.revision, installation.ontologyRelease, JSON.stringify(result)], tx,
  );
  return id;
}

export async function requireSolutionEvidence(db: Database, access: Access, installation: SolutionInstallationRecord,
  baseRelease: string, model: PublishedOntology, basis: string, ids: readonly string[], tx: Sql) {
  const guard = installation.details.evaluationGuard!;
  if (ids.length !== guard.evaluationSuites.length || ids.length !== new Set(ids).size) throw staleEvidence();
  const { rows } = await db.query(
    `SELECT suite_id, suite_revision, result FROM ${db.schema}.scenario_evaluation_runs
     WHERE owner=$1 AND ontology=$2 AND release=$3 AND id=ANY($4::uuid[])
       AND created_at > clock_timestamp() - interval '10 minutes'`,
    [installation.owner, installation.ontology, installation.ontologyRelease, ids], tx,
  );
  const covered = new Set<string>();
  for (const row of rows) {
    const parsed = evidenceSchema.safeParse(row.result);
    if (!parsed.success) throw staleEvidence();
    const proof = parsed.data;
    const suite = guard.evaluationSuites.find(suite => suite.id === row.suite_id && suite.revision === Number(row.suite_revision));
    if (!suite || covered.has(suite.id) || proof.installationId !== installation.id || proof.bundleDigest !== installation.bundleDigest
      || proof.baseRelease !== baseRelease || proof.runtimeId !== model.runtimeId || proof.actor !== evaluationActor(access)
      || proof.guard !== digest(guard) || proof.basis !== basis) throw staleEvidence();
    await readPinnedSolutionSuite(db, access, installation.ontology, suite, tx);
    const scoped = model.scoped(undefined, { base: baseRelease, client: tx });
    const members = suite.set && await solutionEvaluationMembers(db, access, scoped, suite.set.id, tx);
    if ((members ? digest([...members]) : null) !== proof.membership) throw staleEvidence();
    covered.add(suite.id);
  }
  if (covered.size !== guard.evaluationSuites.length) throw staleEvidence();
}
