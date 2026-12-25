/**
 * Unified `FOUNDRY_*` / `MDN_FOUNDRY_*` naming with full backward compatibility for legacy `EIGOS_*`
 * environment variables and `x-eigos-*` HTTP headers.
 *
 * Resolution precedence (highest to lowest):
 *   1. `FOUNDRY_<SUFFIX>`     (canonical open Foundry prefix)
 *   2. `MDN_FOUNDRY_<SUFFIX>` (explicit vendor-scoped alias)
 *   3. `EIGOS_<SUFFIX>`       (deprecated legacy fallback)
 *
 * Header precedence (highest to lowest):
 *   1. `x-foundry-<suffix>`   (canonical HTTP header)
 *   2. `x-eigos-<suffix>`     (deprecated legacy fallback)
 */

export function foundryEnv(
  suffix: string,
  env: Record<string, string | undefined> = process.env,
): string | undefined {
  const canonical = env[`FOUNDRY_${suffix}`];
  if (canonical !== undefined) return canonical;
  const vendor = env[`MDN_FOUNDRY_${suffix}`];
  if (vendor !== undefined) return vendor;
  return env[`EIGOS_${suffix}`];
}

/**
 * Resolves the first non-empty (trimmed) value across `FOUNDRY_* > MDN_FOUNDRY_* > EIGOS_*`.
 * Empty or whitespace-only higher-precedence variables fall through to lower-precedence aliases.
 */
export function foundryEnvNonEmpty(
  suffix: string,
  env: Record<string, string | undefined> = process.env,
): string | undefined {
  for (const key of [`FOUNDRY_${suffix}`, `MDN_FOUNDRY_${suffix}`, `EIGOS_${suffix}`]) {
    const value = env[key];
    if (value !== undefined && value.trim().length > 0) return value;
  }
  return undefined;
}

/**
 * Projects `FOUNDRY_*` and `MDN_FOUNDRY_*` environment keys onto the internal config schema keys
 * while preserving strict precedence (`FOUNDRY_* > MDN_FOUNDRY_* > EIGOS_*`).
 */
export function normalizeFoundryEnv(
  env: Record<string, string | undefined> = process.env,
): Record<string, string | undefined> {
  const out: Record<string, string | undefined> = { ...env };
  // Apply lower-priority vendor prefix first, then canonical FOUNDRY_ prefix so canonical always wins.
  for (const [key, value] of Object.entries(env)) {
    if (key.startsWith('MDN_FOUNDRY_') && value !== undefined) {
      const suffix = key.slice('MDN_FOUNDRY_'.length);
      if (suffix) out[`EIGOS_${suffix}`] = value;
    }
  }
  for (const [key, value] of Object.entries(env)) {
    if (key.startsWith('FOUNDRY_') && value !== undefined) {
      const suffix = key.slice('FOUNDRY_'.length);
      if (suffix) out[`EIGOS_${suffix}`] = value;
    }
  }
  return out;
}

function readHeaderValue(
  headers: Record<string, string | string[] | undefined>,
  name: string,
): string | undefined {
  const direct = headers[name] ?? headers[name.toLowerCase()];
  if (Array.isArray(direct)) return direct[0];
  return typeof direct === 'string' ? direct : undefined;
}

export function foundryHeader(
  headers: Record<string, string | string[] | undefined>,
  suffix: string,
): string | undefined {
  const normalized = suffix.toLowerCase();
  return readHeaderValue(headers, `x-foundry-${normalized}`) ?? readHeaderValue(headers, `x-eigos-${normalized}`);
}
