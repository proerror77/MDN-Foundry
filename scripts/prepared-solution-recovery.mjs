// Deploy this module separately from the verified Foundry Engine and signed Solution artifacts.
import { readFile, realpath } from 'node:fs/promises';
import { isAbsolute, join } from 'node:path';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';

const contract = 'prepared-solution-recovery-v1';
const operations = Object.freeze([
  'prepared_solution_recovery_capability',
  'activate_prepared_solution_recovery',
  'supersede_prepared_solution_upgrade',
]);
const sha256 = /^[0-9a-f]{64}$/u;

/** Add a guarded recovery entry point to a trusted maintenance host using unchanged Engine modules. */
export async function withPreparedSolutionRecovery(bindings, {
  engineRoot, engineCoreDigest, scope, dataConnections,
}) {
  if (typeof engineRoot !== 'string' || !isAbsolute(engineRoot)
    || typeof engineCoreDigest !== 'string' || !sha256.test(engineCoreDigest) || !dataConnections
    || !['ontology', 'owner', 'customerId', 'solutionId'].every(key => typeof scope?.[key] === 'string' && scope[key])) {
    throw new Error('Prepared recovery requires a verified Engine, fixed scope and data connections');
  }
  const root = await realpath(engineRoot);
  const load = path => import(pathToFileURL(join(root, path)).href);
  const [manifest, installer, identity, evidence, implementation] = await Promise.all([
    readFile(join(root, 'implementation.json'), 'utf8').then(JSON.parse),
    load('packages/runtime/solution-packages.js'),
    load('packages/core/identity.js'),
    load('packages/runtime/solution-evaluation-evidence.js'),
    load('packages/runtime/implementation.js'),
  ]);
  if (manifest.digest !== engineCoreDigest || implementation.implementationDigest() !== engineCoreDigest) {
    throw new Error('Prepared recovery Engine does not match the verified core identity');
  }

  const { z } = createRequire(join(root, 'package.json'))('zod');
  const { SolutionInstaller, getSolutionInstallation } = installer;
  const { SolutionActivationConflict, PermissionDenied, requireScope } = identity;
  const { ontology, owner, customerId, solutionId } = scope;
  const expected = Object.freeze({ ontology, owner, customerId, solutionId });
  const digest = z.string().regex(sha256);
  const nonEmptyText = max => z.string().trim().min(1).max(max).refine(value => !value.includes('\0'), 'Must not contain NUL bytes');
  const activateInput = z.strictObject({
    installationId: z.uuid(), release: digest, bundleDigest: digest,
    evaluationEvidenceIds: evidence.evaluationEvidenceIds,
  });
  const supersedeInput = z.strictObject({
    installationId: z.uuid(),
    release: digest,
    bundleDigest: digest,
    expectedEvaluationPlanDigest: digest,
    reason: nonEmptyText(1000),
    approvedBy: nonEmptyText(200).optional(),
  });
  const conflict = (message) => new SolutionActivationConflict('SOLUTION_PREPARED_RECOVERY_CONFLICT', message);

  return {
    ...bindings,
    registerServices(register, db, metadata, actions) {
      bindings.registerServices?.(register, db, metadata, actions);
      if (metadata.ontologyId !== expected.ontology) return;
      const solution = new SolutionInstaller(db, { dataConnections, pipelines: { ...dataConnections, functions: bindings.functions } });
      const table = db.schema + '.solution_installations';
      const ontologyTable = db.schema + '.ontology';
      const releasesTable = db.schema + '.releases';
      const bundlesTable = db.schema + '.candidate_bundles';
      const activationReceiptsTable = db.schema + '.bundle_activation_receipts';

      function requireOperator(access) {
        requireScope(access.principal, 'ontology:write');
        if (access.principal.owner !== expected.owner) throw new PermissionDenied('Prepared recovery owner does not match this host');
        access.requireWriteScope(expected.owner);
        for (const permission of ['edit_definition', 'manage_definition']) {
          access.require(expected.ontology, permission, expected.ontology);
        }
      }

      async function requireReadCommitted(tx) {
        const { rows: [settings] } = await db.query('SHOW transaction_isolation', [], tx);
        const observed = settings?.transaction_isolation ?? 'unknown';
        if (observed !== 'read committed') {
          throw conflict(`Prepared recovery requires PostgreSQL READ COMMITTED on the maintenance connection (observed: ${observed}). `
            + 'Check default_transaction_isolation and connection options.');
        }
      }

      async function requireCatalog(tx) {
        await metadata.requireSolutionEvaluationCatalog(tx);
        const { rows: [catalog] } = await db.query(
          'SELECT row_security_active($1::regclass) AS restricted, has_table_privilege(current_user,$1,\'SELECT\') AS readable',
          [table], tx,
        );
        if (!catalog?.readable || catalog.restricted) throw conflict('Prepared recovery needs complete catalog visibility');
      }

      register('prepared_solution_recovery_capability', 'Read this maintenance host’s guarded Solution recovery capability.',
        z.strictObject({}), false, async access => {
          requireOperator(access);
          return db.withOwner(access.actorOwner, () => db.transaction(async tx => {
            await db.query('SET TRANSACTION READ ONLY', [], tx);
            await access.refresh(tx);
            requireOperator(access);
            await requireReadCommitted(tx);
            await requireCatalog(tx);
            const live = await metadata.active(expected.ontology, tx);
            return { contract, ...expected, actor: access.actorOwner, release: live.release,
              runtimeId: db.runtimeIdForOntology(expected.ontology), engineCoreDigest,
              supportsSupersedePrepared: true, operations: [...operations] };
          }));
        }, { httpOnly: true });

      register('activate_prepared_solution_recovery', 'Activate exactly one approved prepared Solution through the native activation transaction.',
        activateInput, true, async (access, input) => {
          requireOperator(access);
          const guardedMetadata = new Proxy(metadata, {
            get(target, property) {
              if (property !== 'publicationTransaction') {
                const value = Reflect.get(target, property, target);
                return typeof value === 'function' ? value.bind(target) : value;
              }
              return (tenantDb, actor, run, ...options) => target.publicationTransaction(tenantDb, actor, async (tx, asCatalog) => {
                // The writer lock is held. The uniqueness read needs a fresh statement snapshot.
                await requireReadCommitted(tx);
                await access.refresh(tx);
                requireOperator(access);
                const pending = await getSolutionInstallation(db, access, input.installationId, tx);
                if (pending.owner !== expected.owner || pending.ontology !== expected.ontology
                  || pending.customerId !== expected.customerId || pending.solutionId !== expected.solutionId
                  || pending.ontologyRelease !== input.release || pending.bundleDigest !== input.bundleDigest
                  || !pending.details.evaluationGuard || pending.details.rollback
                  || (!['upgrade_prepared', 'installed'].includes(pending.state))) {
                  throw conflict('Prepared recovery does not match the approved scoped upgrade receipt');
                }
                const model = await target.get(pending.ontologyRelease, tx);
                target.checkBindings(model, bindings);
                if (pending.state === 'upgrade_prepared') {
                  await asCatalog(async () => {
                    await requireCatalog(tx);
                    const { rows } = await db.query(
                      `SELECT id FROM ${table} WHERE owner=$1 AND ontology=$2 AND customer_id=$3 AND solution_id=$4
                       AND state='upgrade_prepared' LIMIT 2`,
                      [expected.owner, expected.ontology, expected.customerId, expected.solutionId], tx,
                    );
                    if (rows.length !== 1 || rows[0].id !== pending.id) {
                      throw conflict('Prepared recovery requires exactly one matching prepared upgrade');
                    }
                  });
                }
                // Native activation still checks the lineage, active build, exact runtime, gate and evaluation receipts.
                return run(tx, asCatalog);
              }, ...options);
            },
          });
          const result = await solution.activateUpgrade(access, guardedMetadata, bindings, access, input.installationId,
            input.evaluationEvidenceIds);
          return {
            installation: result.installation,
            ontologyRelease: result.model.release,
            effectivePolicyDigest: result.effectivePolicyDigest,
            effectivePolicies: result.effectivePolicies,
          };
        }, { httpOnly: true });

      register('supersede_prepared_solution_upgrade',
        'Supersede exactly one scoped prepared Solution upgrade so a fresh evaluation plan can be prepared.',
        supersedeInput, true, async (access, input) => {
          requireOperator(access);
          return db.withOwner(access.actorOwner, () => metadata.publicationTransaction(db, access.actorOwner, async (tx, asCatalog) => {
            // The publication advisory lock is held. Uniqueness and state reads need fresh statement snapshots.
            await requireReadCommitted(tx);
            await access.refresh(tx);
            requireOperator(access);
            const pending = await getSolutionInstallation(db, access, input.installationId, tx);
            if (pending.owner !== expected.owner || pending.ontology !== expected.ontology
              || pending.customerId !== expected.customerId || pending.solutionId !== expected.solutionId
              || pending.ontologyRelease !== input.release || !pending.bundleDigest
              || pending.bundleDigest !== input.bundleDigest || pending.details?.rollback
              || !pending.details?.evaluationGuard
              || pending.details.evaluationGuard.evaluationPlanDigest !== input.expectedEvaluationPlanDigest) {
              throw conflict('Prepared supersede does not match the approved scoped upgrade receipt');
            }
            const live = await metadata.active(expected.ontology, tx);
            if (live.release === pending.ontologyRelease) {
              throw conflict('Cannot supersede the live active Ontology release');
            }
            if (pending.state === 'superseded') {
              const prior = pending.details?.supersededPrepared;
              if (!prior || typeof prior !== 'object' || Array.isArray(prior)
                || prior.previousState !== 'upgrade_prepared'
                || prior.expectedEvaluationPlanDigest !== input.expectedEvaluationPlanDigest
                || typeof prior.supersededAt !== 'string' || !prior.supersededAt
                || typeof prior.reason !== 'string' || !prior.reason
                || typeof prior.actor !== 'string' || !prior.actor
                || (prior.approvedBy !== null && (typeof prior.approvedBy !== 'string' || !prior.approvedBy))
                || (prior.release !== undefined && prior.release !== input.release)
                || (prior.bundleDigest !== undefined && prior.bundleDigest !== input.bundleDigest)) {
                throw conflict('Installation was superseded with incompatible metadata');
              }
              await asCatalog(async () => {
                await requireCatalog(tx);
                const { rows: [releaseRow] } = await db.query(
                  `SELECT state, solution_installation_id, body->>'id' AS ontology_id
                   FROM ${releasesTable} WHERE digest=$1`,
                  [pending.ontologyRelease], tx,
                );
                if (!releaseRow || releaseRow.state !== 'superseded'
                  || releaseRow.solution_installation_id !== pending.id
                  || releaseRow.ontology_id !== expected.ontology) {
                  throw conflict('Superseded installation release state does not match governed supersede metadata');
                }
                const { rows: [activated] } = await db.query(
                  `SELECT 1 FROM ${activationReceiptsTable} WHERE release=$1 LIMIT 1`,
                  [pending.ontologyRelease], tx,
                );
                if (activated) {
                  throw conflict('Cannot supersede an already-activated release');
                }
              });
              const { rows: [bundleRow] } = await db.query(
                `SELECT state, ontology_release FROM ${bundlesTable}
                 WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3`,
                [pending.bundleDigest, expected.owner, expected.ontology], tx,
              );
              if (!bundleRow || bundleRow.ontology_release !== pending.ontologyRelease || bundleRow.state !== 'superseded') {
                throw conflict('Superseded installation candidate bundle state does not match governed supersede metadata');
              }
              return {
                superseded: true,
                idempotent: true,
                installationId: pending.id,
                release: pending.ontologyRelease,
                bundleDigest: pending.bundleDigest,
                expectedEvaluationPlanDigest: input.expectedEvaluationPlanDigest,
                supersededPrepared: prior,
                installation: pending,
              };
            }
            if (pending.state !== 'upgrade_prepared') {
              throw conflict('Prepared supersede requires an installation in upgrade_prepared state');
            }
            const { rows: [bundleRow] } = await db.query(
              `SELECT bundle_digest, ontology_release FROM ${bundlesTable}
               WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3 FOR UPDATE`,
              [pending.bundleDigest, expected.owner, expected.ontology], tx,
            );
            if (!bundleRow || bundleRow.ontology_release !== pending.ontologyRelease) {
              throw conflict('Prepared supersede requires a matching candidate bundle for the prepared release');
            }
            await asCatalog(async () => {
              await requireCatalog(tx);
              const { rows: [priv] } = await db.query(
                `SELECT has_table_privilege(current_user, $1, 'SELECT,UPDATE') AS writable_releases,
                        has_table_privilege(current_user, $2, 'SELECT') AS readable_receipts,
                        has_table_privilege(current_user, $3, 'SELECT,UPDATE') AS lockable_ontology`,
                [releasesTable, activationReceiptsTable, ontologyTable], tx,
              );
              if (!priv?.writable_releases || !priv?.readable_receipts || !priv?.lockable_ontology) {
                throw conflict('Prepared recovery needs catalog update privileges on releases');
              }
              const { rows: [livePointer] } = await db.query(
                `SELECT release FROM ${ontologyTable} WHERE id=$1 FOR UPDATE`,
                [expected.ontology], tx,
              );
              if (!livePointer || livePointer.release === pending.ontologyRelease) {
                throw conflict('Cannot supersede the live active Ontology release');
              }
              const { rows: scopedPrepared } = await db.query(
                `SELECT id FROM ${table}
                 WHERE owner=$1 AND ontology=$2 AND customer_id=$3 AND solution_id=$4
                   AND state='upgrade_prepared' LIMIT 2`,
                [expected.owner, expected.ontology, expected.customerId, expected.solutionId], tx,
              );
              if (scopedPrepared.length !== 1 || scopedPrepared[0].id !== pending.id) {
                throw conflict('Prepared supersede requires exactly one matching prepared upgrade');
              }
              const { rows: [releaseRow] } = await db.query(
                `SELECT state, solution_installation_id, body->>'id' AS ontology_id
                 FROM ${releasesTable} WHERE digest=$1 FOR UPDATE`,
                [pending.ontologyRelease], tx,
              );
              if (!releaseRow || releaseRow.state !== 'prepared'
                || releaseRow.solution_installation_id !== pending.id
                || releaseRow.ontology_id !== expected.ontology) {
                throw conflict('Prepared supersede requires a prepared release bound to this installation');
              }
              const { rows: [activated] } = await db.query(
                `SELECT 1 FROM ${activationReceiptsTable} WHERE release=$1 LIMIT 1`,
                [pending.ontologyRelease], tx,
              );
              if (activated) {
                throw conflict('Cannot supersede an already-activated release');
              }
              const { rows: [updatedRelease] } = await db.query(
                `UPDATE ${releasesTable} SET state='superseded'
                 WHERE digest=$1 AND state='prepared' AND solution_installation_id=$2
                 RETURNING digest`,
                [pending.ontologyRelease, pending.id], tx,
              );
              if (!updatedRelease) {
                throw conflict('Prepared release changed concurrently');
              }
            });
            await db.query(
              `UPDATE ${bundlesTable} SET state='superseded'
               WHERE owner=$1 AND ontology=$2 AND (bundle_digest=$3 OR ontology_release=$4) AND state<>'superseded'`,
              [expected.owner, expected.ontology, pending.bundleDigest, pending.ontologyRelease], tx,
            );
            const { rows: [clock] } = await db.query('SELECT transaction_timestamp() AS at', [], tx);
            const supersededAt = new Date(clock.at).toISOString();
            const { rows: [updatedRow] } = await db.query(
              `UPDATE ${table}
               SET state='superseded',
                   details = details || jsonb_build_object(
                     'supersededPrepared',
                     jsonb_build_object(
                       'supersededAt', $3::text,
                       'reason', $4::text,
                       'approvedBy', $5::text,
                       'actor', $6::text,
                       'expectedEvaluationPlanDigest', $7::text,
                       'previousState', 'upgrade_prepared'
                     )
                   )
               WHERE id=$1 AND owner=$2 AND state='upgrade_prepared'
               RETURNING id`,
              [
                pending.id,
                expected.owner,
                supersededAt,
                input.reason,
                input.approvedBy ?? null,
                access.actorOwner,
                input.expectedEvaluationPlanDigest,
              ], tx,
            );
            if (!updatedRow) {
              throw conflict('Prepared installation changed concurrently');
            }
            const updated = await getSolutionInstallation(db, access, pending.id, tx);
            return {
              superseded: true,
              idempotent: false,
              installationId: updated.id,
              release: updated.ontologyRelease,
              bundleDigest: updated.bundleDigest,
              expectedEvaluationPlanDigest: input.expectedEvaluationPlanDigest,
              supersededPrepared: updated.details.supersededPrepared,
              installation: updated,
            };
          }));
        }, { httpOnly: true });
    },
  };
}
