import { createPublicKey } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { isAbsolute } from 'node:path';
import { pathToFileURL } from 'node:url';
import { classificationSchema, combineClassification } from '../packages/ontology/classification.js';
import { foundryEnv } from '../packages/core/env-compat.js';
import { openInstallation } from '../packages/runtime/open-installation.js';
import type { Installation } from '../packages/runtime/installation.js';
import { configuredDataConnectionOptions } from '../packages/runtime/data-connections.js';
import { loadCustomerSolution, SolutionInstaller } from '../packages/runtime/solution-packages.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { upgradePublicationStorage, type StorageUpgradeMode } from '../packages/runtime/upgrade.js';
import { Metadata, type ProjectionTransform } from '../packages/runtime/metadata.js';
import { pruneDeliveryArtifacts, type DeliveryRetentionRun } from '../packages/runtime/snapshot-retention.js';

async function manageDelegation(db: Database, action: string | undefined, args: string[]) {
  const [clientId, ownerOrKeyId, addKeyId, file] = args;
  const keyId = action === 'add' ? addKeyId : ownerOrKeyId;
  if (!clientId?.trim() || clientId.length > 200 ||
      args.length !== (action === 'add' ? 4 : action === 'remove' ? 2 : action === 'show' ? 1 : -1) ||
      (action !== 'show' && (!keyId?.trim() || keyId.length > 200))) {
    throw new Error('Use on-behalf-of add <clientId> <serviceOwner> <keyId> <publicKeyFile>, remove <clientId> <keyId> or show <clientId>');
  }
  let pem: string | undefined;
  if (action === 'add') {
    if (!ownerOrKeyId || !/^[a-f0-9]{64}$/.test(ownerOrKeyId)) throw new Error('Expected the service owner digest');
    const source = (await readFile(file!, 'utf8')).trim();
    if (!/^-----BEGIN PUBLIC KEY-----[A-Za-z0-9+/=\s]+-----END PUBLIC KEY-----$/.test(source)) {
      throw new Error('Expected a single PEM public key');
    }
    const key = createPublicKey(source);
    if (key.asymmetricKeyType !== 'ed25519') throw new Error('Expected an Ed25519 public key');
    pem = key.export({ format: 'pem', type: 'spki' }).toString();
  }
  const table = db.schema + '.on_behalf_of_clients';
  return db.transaction(async client => {
    if (action === 'add') {
      await db.query(`INSERT INTO ${table}(client_id,service_owner) VALUES ($1,$2) ON CONFLICT DO NOTHING`, [clientId, ownerOrKeyId], client);
    }
    const row = (await db.query<{service_owner: string; keys: Record<string,string>}>(
      `SELECT service_owner, keys FROM ${table} WHERE client_id=$1 FOR UPDATE`, [clientId], client)).rows[0];
    const keys = new Map(Object.entries(row?.keys ?? {}));
    if (action === 'add') {
      if (row?.service_owner !== ownerOrKeyId) throw new Error('Cannot change the registered service owner');
      if (keys.has(keyId!) && keys.get(keyId!) !== pem) throw new Error('Use a new key ID to rotate a key');
      keys.set(keyId!, pem!);
      if (keys.size > 2) throw new Error('At most two keys can be registered per client');
    } else if (action === 'remove') keys.delete(keyId!);
    // Even when empty, the binding continues to constrain saved and deferred work.
    if (row && action !== 'show') await db.query(`UPDATE ${table} SET keys=$2 WHERE client_id=$1`, [clientId, Object.fromEntries(keys)], client);
    return { clientId, serviceOwner: row?.service_owner ?? null, keyIds: [...keys.keys()].sort() };
  });
}

export async function manageInstallation(installation: Installation, [command, argument, ...remaining]: string[]) {
  if (command === 'check' || command === 'export') {
    const { model } = installation;
    if (command === 'export') {
      if (!argument) throw new Error('Provide the path for the exported definition package');
      await writeFile(argument, JSON.stringify({ format: 'eigos-ontology-package-v1', ontology: model.document.id,
        version: model.document.version, digest: model.digest, document: model.document }) + '\n');
    } else console.log(JSON.stringify({ id: model.document.id, version: model.document.version, digest: model.digest,
      objects: model.objects.size, interfaces: model.interfaces.size, links: model.links.size, actions: model.actions.size, functions: model.functions.size }));
  } else if (['initialize', 'upgrade', 'enable-owner-isolation', 'grant-business', 'grant-modeler', 'grant-reviewer', 'client-clearance', 'on-behalf-of', 'prepare', 'publish', 'activate', 'prune-projections', 'retire-semantic-index', 'reconcile-solution-install'].includes(command ?? '')) {
    const opened = openInstallation(installation);
    const { db } = opened;
    const adminUrl = process.env.ADMIN_DATABASE_URL ?? foundryEnv('ADMIN_DATABASE_URL');
    const catalogDb = adminUrl && adminUrl !== process.env.DATABASE_URL
      ? new Database(adminUrl, foundryEnv('PG_SCHEMA'), db.runtimeId, undefined, false, undefined, undefined, db.ontologyRuntimeIds)
      : undefined;
    const metadata = catalogDb ? new Metadata(db, installation.model.document.id, catalogDb) : opened.metadata;
    const adminOrPrimary = catalogDb ?? db;
    const { model } = installation;
    const publisher = { owner: foundryEnv('PUBLISHER_SUBJECT') ?? 'deployment', scopes: [] };
    try {
      if (command === 'initialize' || command === 'upgrade') {
        if (command === 'upgrade') {
          const mode = resolveUpgradeMigrationMode([argument, ...remaining]);
          const upgradeResult = await upgradePublicationStorage(adminOrPrimary, { mode });
          await installation.upgradeData?.(adminOrPrimary, installation.model);
          if (mode === 'online') {
            console.log(JSON.stringify({ mode, applied: upgradeResult.applied, skipped: upgradeResult.skipped, lockRetries: upgradeResult.lockRetries }));
          }
        } else await initializeDatabase(adminOrPrimary);
        await setGrants(adminOrPrimary, publisher.owner, [{ resource: model.document.id, permission: 'manage_definition' }]);
      } else if (command === 'enable-owner-isolation') {
        console.log(JSON.stringify(await installOwnerIsolation(adminOrPrimary)));
      } else if (command === 'on-behalf-of') {
        console.log(JSON.stringify(await manageDelegation(adminOrPrimary, argument, remaining)));
      } else if (command === 'client-clearance') {
        const [clientId, json] = remaining;
        if (!clientId?.trim() || clientId.length > 200 || remaining.length !== (argument === 'set' ? 2 : 1)) {
          throw new Error('Use client-clearance set <clientId> <JSON>, show <clientId> or remove <clientId>');
        }
        const table = adminOrPrimary.schema + '.client_clearances';
        if (argument === 'set') {
          const clearance = combineClassification(classificationSchema.parse(JSON.parse(json!)));
          await adminOrPrimary.query(`INSERT INTO ${table}(client_id,clearance) VALUES($1,$2)
            ON CONFLICT(client_id) DO UPDATE SET clearance=excluded.clearance`, [clientId, clearance]);
        } else if (argument === 'remove') {
          await adminOrPrimary.query(`DELETE FROM ${table} WHERE client_id=$1`, [clientId]);
        } else if (argument !== 'show') throw new Error('Expected set, show or remove');
        const row = (await adminOrPrimary.query(`SELECT clearance FROM ${table} WHERE client_id=$1`, [clientId])).rows[0];
        console.log(JSON.stringify({ clientId, clearance: row?.clearance ?? null }));
      } else if (command === 'grant-modeler' || command === 'grant-reviewer') {
        if (!argument?.trim() || argument.length > 200) throw new Error('Provide the verified owner');
        await adminOrPrimary.query(`INSERT INTO ${adminOrPrimary.schema}.resource_grants(subject,resource,permission)
          VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, [argument, model.document.id,
          command === 'grant-modeler' ? 'edit_definition' : 'manage_definition']);
      } else if (command === 'grant-business') {
        if (!argument) throw new Error('Provide the verified owner');
        await setGrants(adminOrPrimary, argument, businessGrants(model, db.sandboxEnabled));
      } else if (command === 'reconcile-solution-install') {
        const [packagePath, overlayPath, expectedRelease] = remaining;
        if (!argument || !packagePath || !overlayPath || !expectedRelease) {
          throw new Error('Provide the verified owner, absolute Solution package and overlay paths, and expected live release digest');
        }
        const options = configuredDataConnectionOptions();
        if (!options) throw new Error('Configure the Solution data connection input and snapshot directories');
        const { pkg, overlay, resolved } = await loadCustomerSolution(packagePath, overlayPath);
        await db.withOwner(argument, async () => {
          const principal = await Access.load(db, { owner: argument, scopes: ['ontology:read','ontology:write'] });
          const actor = resolved.organizationId ? principal.forOrganization(resolved.organizationId) : principal;
          const publisherAccess = await Access.load(adminOrPrimary, publisher);
          const result = await new SolutionInstaller(db, { dataConnections: options }).reconcileLegacyInstall(
            actor, metadata, installation.assemble(db), publisherAccess, pkg, overlay, expectedRelease,
          );
          console.log(JSON.stringify({ installationId: result.installation.id, release: result.model.release }));
        });
      } else if (command === 'prune-projections') {
        const access = await Access.load(db, publisher);
        console.log(JSON.stringify(await metadata.pruneRetiredProjections(access, model.document.id)));
      } else if (command === 'retire-semantic-index') {
        if (!argument) throw new Error('Provide the name of the semantic index to retire');
        const access = await Access.load(db, publisher);
        console.log(JSON.stringify(await metadata.retireSemanticIndex(access, argument, model.document.id)));
      } else {
        await db.withOwner(publisher.owner, async () => {
          const access = await Access.load(db, publisher), bindings = installation.assemble(db);
          let transform: ProjectionTransform | undefined;
          if (command !== 'activate' && argument) {
            if (!isAbsolute(argument)) throw new Error('Use an absolute source transformation module path');
            transform = (await import(pathToFileURL(argument).href)).project;
            if (typeof transform !== 'function') throw new Error('Transformation module must export project(ref, properties)');
          }
          if (command === 'activate' && (!argument || (await metadata.get(argument)).document.id !== model.document.id))
            throw new Error('Select a candidate from this installation');
          const published = command === 'activate' ? await metadata.activate(argument!, bindings, access)
            : command === 'prepare' ? await metadata.prepare(model.document, bindings, access, transform)
            : await metadata.publish(model.document, bindings, access, transform);
          if (command !== 'prepare') await installation.afterActivation?.(db, published);
          console.log(JSON.stringify({ release: published.release, definition: published.digest, projection: published.projection, runtime: published.runtimeId }));
        });
      }
    } finally {
      await catalogDb?.close();
      await db.close();
    }
  } else if (command === 'prune-delivery-artifacts') {
    const run = deliveryRetentionRun([argument, ...remaining]);
    const { db } = openInstallation(installation);
    const adminUrl = process.env.ADMIN_DATABASE_URL ?? foundryEnv('ADMIN_DATABASE_URL');
    const schemaOwner = adminUrl && adminUrl !== process.env.DATABASE_URL
      ? new Database(adminUrl, foundryEnv('PG_SCHEMA'), db.runtimeId, undefined, false, undefined, undefined, db.ontologyRuntimeIds)
      : db;
    try {
      const snapshotRoot = configuredDataConnectionOptions()?.snapshotStorageRoot;
      console.log(JSON.stringify(await pruneDeliveryArtifacts(schemaOwner, snapshotRoot, run)));
    } finally {
      if (schemaOwner !== db) await schemaOwner.close();
      await db.close();
    }
  } else throw new Error('Unsupported installation command: ' + command);
}

/** Resolves storage upgrade mode from CLI flags (`--online`, `--maintenance`, `--mode=online|maintenance`) or `MDN_MIGRATION_MODE` / `FOUNDRY_MIGRATION_MODE`. */
export function resolveUpgradeMigrationMode(
  args: (string | undefined)[],
  env: Record<string, string | undefined> = process.env,
): StorageUpgradeMode {
  let cliMode: StorageUpgradeMode | undefined;
  for (const arg of args) {
    if (!arg) continue;
    if (arg === '--online') {
      cliMode = 'online';
    } else if (arg === '--maintenance') {
      cliMode = 'maintenance';
    } else if (arg.startsWith('--mode=')) {
      const value = arg.slice('--mode='.length).trim().toLowerCase();
      if (value !== 'online' && value !== 'maintenance') {
        throw new Error(`Unsupported upgrade mode "${value}"; use --online, --maintenance, or --mode=online|maintenance`);
      }
      cliMode = value;
    } else {
      throw new Error(`Unknown upgrade option ${arg}; use --online, --maintenance, or --mode=online|maintenance`);
    }
  }
  if (cliMode) return cliMode;
  const envRaw = (env.MDN_MIGRATION_MODE ?? foundryEnv('MIGRATION_MODE', env))?.trim().toLowerCase();
  if (!envRaw) return 'maintenance';
  if (envRaw !== 'online' && envRaw !== 'maintenance') {
    throw new Error(`Invalid MDN_MIGRATION_MODE "${envRaw}"; expected "online" or "maintenance"`);
  }
  return envRaw;
}

/** `prune-delivery-artifacts [--dry-run] [--days=30] [--payload-days=7] [--owner=OWNER]` */
function deliveryRetentionRun(args: (string | undefined)[]): DeliveryRetentionRun {
  const run: DeliveryRetentionRun = { days: 30, payloadDays: 7, dryRun: false };
  for (const arg of args) {
    if (!arg) continue;
    const match = /^--(dry-run|days|payload-days|owner)(?:=(.+))?$/.exec(arg);
    if (!match) throw new Error(`Unknown option ${arg}; use --dry-run, --days=N, --payload-days=N or --owner=OWNER`);
    const [, flag, value] = match;
    if (flag === 'dry-run') {
      if (value !== undefined) throw new Error('--dry-run takes no value');
      run.dryRun = true;
    } else if (value === undefined) throw new Error(`Give --${flag} a value`);
    else if (flag === 'owner') run.owner = value;
    else {
      const days = Number(value);
      if (!Number.isInteger(days) || days < 1) throw new Error(`--${flag} needs a positive whole number of days`);
      if (flag === 'days') run.days = days;
      else run.payloadDays = days;
    }
  }
  return run;
}
