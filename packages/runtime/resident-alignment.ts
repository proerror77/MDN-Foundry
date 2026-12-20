import { z } from 'zod';
import { Conflict, digest } from '../core/identity.js';
import type { Database, Sql } from './database.js';

const hash = z.string().regex(/^[0-9a-f]{64}$/);
const name = z.string().min(1).max(200);
const extension = z.strictObject({
  installationId: z.uuid(), release: hash, solutionId: name, customerId: name, version: name,
  packageDigest: hash, solutionConfigDigest: hash, overlayDigest: hash,
});

export const residentSuccessor = z.strictObject({
  installationId: z.uuid(), expectedInstallationRelease: hash, expectedInstallationBundleDigest: hash,
  expectedAlignmentRelease: hash, expectedAlignmentBundleDigest: hash, expectedAlignmentReceiptDigest: hash,
  expectedLiveRelease: hash, expectedLiveRuntimeId: hash, expectedReleaseChain: z.array(hash).min(2).max(128),
  expectedExtensions: z.array(extension).max(64),
  package: z.record(z.string(), z.unknown()), overlay: z.record(z.string(), z.unknown()),
  archiveDigest: hash, changeRequestId: z.uuid(), planDigest: hash, reason: z.string().trim().min(1).max(1000),
  actor: name, owner: name, ontology: name,
});
export type ResidentSuccessor = z.infer<typeof residentSuccessor>;

const decision = z.strictObject({
  changeRequestId: z.uuid(), planDigest: hash, inputDigest: hash,
  requestedBy: name, approvedBy: name, expiresAt: z.iso.datetime({ offset: true }),
});

// Trusted maintenance adapters authenticate the signed plan and enforce the site's approval policy.
// No API handler accepts a caller-provided decision. Check twice, around the only bundle write.
export async function residentApproval(db: Database, tx: Sql, input: ResidentSuccessor,
  verify: (scope: ResidentSuccessor) => Promise<unknown>) {
  const approval = decision.parse(await verify(structuredClone(input)));
  const { rows: [clock] } = await db.query('SELECT clock_timestamp() AS now', [], tx);
  if (approval.changeRequestId !== input.changeRequestId || approval.planDigest !== input.planDigest
    || approval.inputDigest !== digest(input) || Date.parse(approval.expiresAt) <= clock!.now.getTime()) {
    throw new Conflict('Expected current authorization for the exact resident alignment plan');
  }
  return approval;
}

// The publication lock serializes installation and release writes. Inspect all owners, not just
// the tenant-visible subset. A workshop extension without a bundle is not a publication claim.
export async function lockResidentChain(db: Database, tx: Sql, input: ResidentSuccessor,
  solutionId: string, previous: { runtimeId: string; definitionDigest: string; version: string }, definition: string) {
  const s = db.schema;
  const chain = input.expectedReleaseChain;
  if (chain[0] !== input.expectedAlignmentRelease || chain.at(-1) !== input.expectedLiveRelease
    || new Set(chain).size !== chain.length) throw new Conflict('Invalid resident alignment chain');
  const { rows: [catalog] } = await db.query(
    `SELECT bool_and(NOT row_security_active(t::regclass)) AS unrestricted FROM unnest($1::text[]) AS t`,
    [['solution_installations','solution_installation_alignments','solution_alignment_successors','releases'].map(t => s+'.'+t)], tx);
  if (!catalog?.unrestricted) throw new Conflict('Resident alignment requires unrestricted catalog visibility');

  // The prepared path pins a future evaluation guard to its exact alignment release.
  // A resident operation must never replace that guard with unguarded evidence.
  const prepared = await db.query(
    `SELECT 1 FROM ${s}.solution_alignment_successors
     WHERE ontology_release=$1 AND prepared_id IS NOT NULL`, [chain[0]], tx);
  if (prepared.rowCount) throw new Conflict('Cannot advance a guarded prepared migration through resident alignment');

  const { rows } = await db.query(
    `SELECT r.digest,r.prepared_from,r.state,r.runtime_id,r.definition_digest,r.body->>'version' AS version,
       EXISTS (SELECT 1 FROM ${s}.solution_installation_alignments WHERE ontology_release=r.digest)
       OR EXISTS (SELECT 1 FROM ${s}.solution_alignment_successors WHERE ontology_release=r.digest) AS aligned,
       EXISTS (SELECT 1 FROM ${s}.releases c WHERE c.prepared_from=r.digest AND c.state IN ('active','retired')
         AND NOT(c.digest=ANY($1))) AS fork
     FROM unnest($1::text[]) WITH ORDINALITY chain(id,n)
     JOIN ${s}.releases r ON r.digest=chain.id
     WHERE r.body->>'id'=$2 AND r.solution_installation_id IS NULL
     ORDER BY chain.n FOR UPDATE OF r`, [chain,input.ontology],tx);
  if (rows.length !== chain.length || rows[0]?.runtime_id !== previous.runtimeId
    || rows[0]?.definition_digest !== previous.definitionDigest || rows[0]?.version !== previous.version
    || rows.at(-1)?.runtime_id !== input.expectedLiveRuntimeId || rows.at(-1)?.definition_digest !== definition
    || rows.some((r,i) => r.fork || r.state !== (i === chain.length - 1 ? 'active' : 'retired')
      || !hash.safeParse(r.runtime_id).success || r.aligned !== (i === 0)
      || (i > 0 && r.prepared_from !== chain[i-1]))) {
    throw new Conflict('Expected the complete unclaimed published resident release chain');
  }
  // An installed extension can still refer to a generation older than the predecessor.
  // Its identity must stay in scope across an arbitrary number of engine round trips.
  const { rows: claims } = await db.query(
    `SELECT id AS "installationId", ontology_release AS release, solution_id AS "solutionId",
            customer_id AS "customerId", solution_version AS version, package_digest AS "packageDigest",
            solution_config_digest AS "solutionConfigDigest", overlay_digest AS "overlayDigest",
            owner, ontology, state, bundle_digest
       FROM ${s}.solution_installations
      WHERE ontology_release=ANY($1) OR (ontology=$2 AND state='upgrade_prepared')
         OR (ontology=$2 AND owner=$3 AND state='installed' AND bundle_digest IS NULL)
      ORDER BY id FOR UPDATE`, [chain,input.ontology,input.owner],tx);
  const installed = [];
  for (const {owner, ontology, state, bundle_digest, ...row} of claims) {
    if (state === 'upgrade_prepared' || owner !== input.owner || ontology !== input.ontology
      || bundle_digest !== null || row.solutionId === solutionId) {
      throw new Conflict('Pending upgrade or conflicting resident installation claim');
    }
    if (state === 'installed') installed.push(row);
  }
  if (digest(installed) !== digest(input.expectedExtensions)) throw new Conflict('Resident extension set changed');
}
