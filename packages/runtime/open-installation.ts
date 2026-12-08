import { foundryEnv } from '../core/env-compat.js';
import type { Installation, InstalledRuntime } from './installation.js';
import { implementationDigest } from './implementation.js';
import { Database, type OntologyRuntimeIdsInput } from './database.js';
import { Metadata } from './metadata.js';

export interface OpenInstallationOptions {
  /** Additional co-hosted installations sharing this Database pool; each receives its own per-ontology runtimeId. */
  extraInstallations?: readonly Installation[];
  /** Additional explicit per-ontology runtimeIds or implementation digests. */
  ontologyRuntimeIds?: OntologyRuntimeIdsInput;
}

export function openInstallation(installation: Installation, options?: OpenInstallationOptions) {
  if (!process.env.DATABASE_URL) throw new Error('DATABASE_URL is required');
  const coreDigest = implementationDigest();
  const primaryRuntimeId = installation.runtimeId(coreDigest);
  const perOntology = new Map<string, string>();
  if (options?.extraInstallations?.length) {
    perOntology.set(installation.model.document.id, primaryRuntimeId);
    for (const extra of options.extraInstallations) {
      perOntology.set(extra.model.document.id, extra.runtimeId(coreDigest));
    }
  }
  const db = new Database(
    process.env.DATABASE_URL,
    foundryEnv('PG_SCHEMA'),
    primaryRuntimeId,
    process.env.QUERY_DATABASE_URL,
    undefined,
    undefined,
    undefined,
    perOntology.size > 0 ? perOntology : undefined,
  );
  if (options?.ontologyRuntimeIds) {
    db.registerOntologyRuntimeIds(options.ontologyRuntimeIds, coreDigest);
  }
  return { installation, db, metadata: new Metadata(db, installation.model.document.id) };
}

export async function checkInstallation(installation: Installation, metadata: Metadata, runtime: InstalledRuntime) {
  const active = await metadata.active();
  if (installation.expectedDefinition && active.digest !== installation.expectedDefinition &&
      !(installation.allowReviewedDefinitions && await metadata.reviewedFrom(active, installation.expectedDefinition)))
    throw new Error('Activate the definition selected in the installation manifest before starting this role');
  metadata.checkBindings(active, runtime);
}
