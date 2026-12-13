// Deploy this module separately from the verified Foundry Engine and signed Solution artifacts.
import { readFile, realpath } from 'node:fs/promises';
import { isAbsolute, join } from 'node:path';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';

const contract = 'prepared-solution-recovery-v1';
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
  const activateInput = z.strictObject({
    installationId: z.uuid(), release: digest, bundleDigest: digest,
    evaluationEvidenceIds: evidence.evaluationEvidenceIds,
  });
  const conflict = (message) => new SolutionActivationConflict('SOLUTION_PREPARED_RECOVERY_CONFLICT', message);

  return {
    ...bindings,
    registerServices(register, db, metadata, actions) {
      bindings.registerServices?.(register, db, metadata, actions);
      if (metadata.ontologyId !== expected.ontology) return;
      const solution = new SolutionInstaller(db, { dataConnections, pipelines: { ...dataConnections, functions: bindings.functions } });
      const table = db.schema + '.solution_installations';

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
              runtimeId: db.runtimeIdForOntology(expected.ontology), engineCoreDigest };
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
          return { installation: result.installation, ontologyRelease: result.model.release };
        }, { httpOnly: true });
    },
  };
}
