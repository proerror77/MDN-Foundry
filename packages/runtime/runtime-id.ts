import { digest } from '../core/identity.js';

export type OntologyRuntimeIdMapInput =
  | ReadonlyMap<string, string>
  | Readonly<Record<string, string>>;

export type OntologyImplementationDigestMapInput =
  | ReadonlyMap<string, string | null>
  | Readonly<Record<string, string | null>>;

export interface OntologyRuntimeIdOptions {
  /** Engine core implementation digest (defaults to `implementationDigest()`). */
  engineCoreDigest?: string;
  /** Per-ontology implementation SHA-256 digests (`ontologyId -> sha256 | null`), combined with `engineCoreDigest`. */
  implementationDigests?: OntologyImplementationDigestMapInput;
  /** Explicit per-ontology runtimeIds (`ontologyId -> runtimeId`). Overrides `implementationDigests` for the same ontology. */
  ontologyRuntimeIds?: OntologyRuntimeIdMapInput;
}

export type OntologyRuntimeIdsInput = OntologyRuntimeIdMapInput | OntologyRuntimeIdOptions;

export interface RuntimeIdSource {
  readonly runtimeId: string;
  runtimeIdForOntology?(ontologyId?: string): string;
}

/** Computes the canonical runtimeId for an ontology from the engine core digest and optional implementation SHA-256. */
export function computeOntologyRuntimeId(engineCoreDigest: string, implementationSha256: string | null = null): string {
  const core = engineCoreDigest.trim();
  if (!core) throw new Error('Engine core digest must be a non-empty string');
  const impl = implementationSha256 === null || implementationSha256 === undefined ? null : implementationSha256.trim();
  if (impl !== null && !impl) throw new Error('Ontology implementation digest must be non-empty or null');
  return digest([core, impl]);
}

/** Computes a per-ontology runtimeId map from the engine core digest and per-ontology implementation SHA-256 digests. */
export function computeOntologyRuntimeIds(
  engineCoreDigest: string,
  implementationDigests: OntologyImplementationDigestMapInput,
): Record<string, string> {
  const entries = implementationDigests instanceof Map
    ? [...implementationDigests.entries()]
    : Object.entries(implementationDigests);
  const resolved: Record<string, string> = {};
  for (const [ontologyId, implDigest] of entries) {
    const id = ontologyId.trim();
    if (!id) throw new Error('Ontology ID in implementationDigests must be non-empty');
    resolved[id] = computeOntologyRuntimeId(engineCoreDigest, implDigest);
  }
  return resolved;
}

/** Resolves the active runtimeId for an ontology, falling back to the host `db.runtimeId` when unconfigured. */
export function resolveRuntimeId(db: RuntimeIdSource, ontologyId?: string): string {
  return typeof db.runtimeIdForOntology === 'function'
    ? db.runtimeIdForOntology(ontologyId)
    : db.runtimeId;
}

export function isOntologyRuntimeIdOptions(input: OntologyRuntimeIdsInput): input is OntologyRuntimeIdOptions {
  if (input instanceof Map || !input || typeof input !== 'object') return false;
  if ('implementationDigests' in input || 'ontologyRuntimeIds' in input) return true;
  const keys = Object.keys(input);
  return keys.length === 1 && keys[0] === 'engineCoreDigest' && typeof (input as OntologyRuntimeIdOptions).engineCoreDigest === 'string';
}
