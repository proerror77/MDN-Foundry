import { z } from 'zod';
import { Conflict, digest } from '../core/identity.js';
import type { Database, Sql } from './database.js';
import type { SolutionEvaluationGuard } from './solution-evaluation-evidence.js';
import type { AlignmentMigration, SolutionInstallationRecord } from './solution-packages.js';

const actor = z.string().trim().min(1).max(200);
const approvalSchema = z.object({
  changeRequestId: z.uuid(), planDigest: z.string().regex(/^[0-9a-f]{64}$/),
  requestedBy: actor, approvedBy: actor, expiresAt: z.iso.datetime({ offset: true }),
});

// A refresh may advance existing trial evidence. It cannot substitute a policy, suite or object set.
export function migrationGuard(original: SolutionEvaluationGuard, refresh?: SolutionEvaluationGuard) {
  if (!refresh) return original;
  if (refresh.evaluationPolicyDigest !== original.evaluationPolicyDigest
    || refresh.evaluationPlanDigest === original.evaluationPlanDigest
    || refresh.evaluationSuites.length !== original.evaluationSuites.length
    || !refresh.evaluationSuites.some((suite, i) => suite.trialDigest !== original.evaluationSuites[i]!.trialDigest)
    || refresh.evaluationSuites.some((suite, i) => {
      const prior = original.evaluationSuites[i]!;
      return suite.id !== prior.id || digest(suite.set ?? null) !== digest(prior.set ?? null)
        || suite.revision !== prior.revision + (suite.trialDigest === prior.trialDigest ? 0 : 1);
    })) {
    throw new Conflict('Only a pinned evidence refresh of the original evaluation suites is allowed');
  }
  return refresh;
}

// The verifier is supplied by the trusted maintenance host, never by an API caller.
// It must authenticate the decision and match the full scoped plan before returning.
export async function verifiedApproval(db: Database, tx: Sql, input: AlignmentMigration,
  verify: (checked: AlignmentMigration) => Promise<unknown>) {
  const checked = await verify(structuredClone(input));
  const proof = approvalSchema.parse(checked);
  const { package: _pkg, overlay: _overlay, ...scope } = input;
  const approved = checked as Record<string, unknown>;
  if (Object.hasOwn(approved, 'newEvaluationGuard') !== Object.hasOwn(scope, 'newEvaluationGuard')
    || Object.entries(scope).some(([key, value]) => !Object.hasOwn(approved, key) || digest(approved[key]) !== digest(value))) {
    throw new Conflict('Alignment migration requires independent approval of the exact scope');
  }
  const { rows: [clock] } = await db.query('SELECT clock_timestamp() AS now', [], tx);
  if (proof.changeRequestId !== input.changeRequestId || proof.planDigest !== input.planDigest
    || proof.requestedBy.toLowerCase() === proof.approvedBy.toLowerCase()
    || Date.parse(proof.expiresAt) <= clock!.now.getTime()) {
    throw new Conflict('Alignment migration requires a current independent approval for the exact plan');
  }
  return proof;
}

// Caller holds the publication lock and live pointer, with unrestricted catalog visibility.
export async function lockRuntimeSuccessors(db: Database, tx: Sql, input: AlignmentMigration,
  anchor: SolutionInstallationRecord, oldRuntime: string, definition: string) {
  const s = db.schema;
  const chain = input.expectedReleaseChain;
  if (chain[0] !== input.expectedAlignmentRelease || chain.at(-1) !== input.expectedLiveRelease
    || new Set(chain).size !== chain.length) throw new Conflict('Invalid alignment release chain');
  const { rows: [catalog] } = await db.query(
    `SELECT bool_and(NOT row_security_active(t::regclass)) AS unrestricted FROM unnest($1::text[]) AS t`,
    [['solution_installations', 'solution_installation_alignments', 'solution_alignment_successors',
      'bundle_activation_receipts', 'candidate_bundles', 'releases'].map(name => s + '.' + name)], tx,
  );
  if (!catalog?.unrestricted) throw new Conflict('Alignment migration requires unrestricted catalog visibility');

  // All published edges must be accounted for. The stale prepared sibling is not a publication.
  const { rows } = await db.query(
    `SELECT r.digest, r.prepared_from, r.runtime_id, r.state,
       EXISTS (SELECT 1 FROM ${s}.solution_installations WHERE ontology_release=r.digest)
       OR EXISTS (SELECT 1 FROM ${s}.solution_installation_alignments WHERE ontology_release=r.digest)
       OR EXISTS (SELECT 1 FROM ${s}.solution_alignment_successors WHERE ontology_release=r.digest) AS claimed,
       EXISTS (SELECT 1 FROM ${s}.releases c WHERE c.prepared_from=r.digest AND c.state IN ('retired','active')
                AND NOT(c.digest=ANY($1))) AS fork
     FROM unnest($1::text[]) WITH ORDINALITY chain(id,n)
     JOIN ${s}.releases r ON r.digest=chain.id JOIN ${s}.releases base ON base.digest=$2
     WHERE r.definition_digest=$3 AND r.body->>'id'=$4 AND r.body=base.body AND r.projection=base.projection
       AND r.bindings=base.bindings AND r.transform_id IS NOT DISTINCT FROM base.transform_id
       AND r.affected_types IS NOT DISTINCT FROM base.affected_types AND r.solution_installation_id IS NULL
     ORDER BY chain.n FOR UPDATE OF r`, [chain, chain[0], definition, anchor.ontology], tx,
  );
  if (rows.length !== chain.length || rows[0]?.runtime_id !== oldRuntime || rows.at(-1)?.runtime_id !== input.expectedLiveRuntimeId
    || rows.some((r, i) => r.fork || r.state !== (i === chain.length - 1 ? 'active' : 'retired')
      || !/^[0-9a-f]{64}$/.test(r.runtime_id)
      || (i > 0 && (r.claimed || r.prepared_from !== chain[i - 1] || r.runtime_id === rows[i - 1]?.runtime_id)))) {
    throw new Conflict('Expected a complete unclaimed runtime-only successor chain');
  }

  const p = input.prepared;
  const { rows: pending } = await db.query(
    `SELECT id FROM ${s}.solution_installations
     WHERE owner=$1 AND ontology=$2 AND customer_id=$3 AND solution_id=$4 AND state='upgrade_prepared' LIMIT 2 FOR UPDATE`,
    [anchor.owner, anchor.ontology, anchor.customerId, anchor.solutionId], tx,
  );
  const release = await db.query(
    `SELECT 1 FROM ${s}.releases WHERE digest=$1 AND solution_installation_id=$2 AND body->>'id'=$3
       AND prepared_from=$4 AND state='prepared'
       AND NOT EXISTS (SELECT 1 FROM ${s}.bundle_activation_receipts WHERE release=$1) FOR UPDATE`,
    [p.release, p.installationId, anchor.ontology, chain[0]], tx,
  );
  const bundles = await db.query(
    `SELECT owner, ontology, bundle_digest, base_bundle_digest FROM ${s}.candidate_bundles
     WHERE ontology_release=$1 AND state<>'superseded' FOR UPDATE`, [p.release], tx,
  );
  const bundle = bundles.rows[0];
  if (pending.length !== 1 || pending[0]?.id !== p.installationId || release.rowCount !== 1 || bundles.rowCount !== 1
    || bundle?.owner !== anchor.owner || bundle.ontology !== anchor.ontology || bundle.bundle_digest !== p.bundleDigest
    || bundle.base_bundle_digest !== input.expectedAlignmentBundleDigest) {
    throw new Conflict('Expected exactly one unactivated prepared upgrade bound to the previous alignment');
  }
}

// Same three state transitions and supersededPrepared metadata as the maintenance recovery adapter.
// The caller has already locked and verified the exact release, installation and sole bundle.
export async function retirePrepared(db: Database, tx: Sql, input: AlignmentMigration, owner: string,
  executedBy: string, approvedBy: string, asCatalog: <R>(operation: () => Promise<R>) => Promise<R>) {
  const p = input.prepared;
  const release = await asCatalog(() => db.query(
    `UPDATE ${db.schema}.releases SET state='superseded'
     WHERE digest=$1 AND solution_installation_id=$2 AND state='prepared'`, [p.release, p.installationId], tx,
  ));
  const bundle = await db.query(
    `UPDATE ${db.schema}.candidate_bundles SET state='superseded'
     WHERE owner=$1 AND bundle_digest=$2 AND ontology_release=$3 AND state<>'superseded'`, [owner, p.bundleDigest, p.release], tx,
  );
  const pending = await db.query(
    `UPDATE ${db.schema}.solution_installations SET state='superseded',
       details=details || jsonb_build_object('supersededPrepared', $3::jsonb || jsonb_build_object('supersededAt', clock_timestamp()))
     WHERE owner=$1 AND id=$2 AND state='upgrade_prepared'`,
    [owner, p.installationId, JSON.stringify({
      previousState: 'upgrade_prepared', expectedEvaluationPlanDigest: p.expectedEvaluationPlanDigest,
      actor: executedBy, approvedBy, reason: input.reason, changeRequestId: input.changeRequestId, planDigest: input.planDigest,
    })], tx,
  );
  if (release.rowCount !== 1 || bundle.rowCount !== 1 || pending.rowCount !== 1) throw new Conflict('Prepared target changed');
}
