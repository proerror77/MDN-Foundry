import { existsSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

export const FALLBACK_ENGINE_VERSION = '0.20.3';
let cachedVersion: string | undefined;

/**
 * Resolves the `@mdn-foundry/engine` package version from `package.json`,
 * working identically in source (`tsx`), compiled `dist/`, `dist/engine/`,
 * release packs, and standalone bytecode bundles.
 */
export function foundryEngineVersion(): string {
  if (cachedVersion) return cachedVersion;
  const envVersion = process.env.FOUNDRY_ENGINE_VERSION?.trim();
  if (envVersion) return (cachedVersion = envVersion);

  const starts: string[] = [];
  try {
    if (typeof import.meta !== 'undefined' && typeof import.meta.url === 'string' && import.meta.url) {
      starts.push(dirname(fileURLToPath(import.meta.url)));
    }
  } catch {
    // Bundled CJS / Node SEA runtime without file-backed import.meta.url.
  }
  if (process.argv[1]) starts.push(dirname(process.argv[1]));
  starts.push(process.cwd());

  for (const start of starts) {
    let dir = start;
    for (let depth = 0; depth < 6; depth++) {
      const pkgPath = join(dir, 'package.json');
      if (existsSync(pkgPath)) {
        try {
          const parsed = JSON.parse(readFileSync(pkgPath, 'utf8')) as { name?: unknown; version?: unknown };
          if (typeof parsed.version === 'string' && parsed.version.trim()) {
            if (!parsed.name || parsed.name === '@mdn-foundry/engine') {
              return (cachedVersion = parsed.version.trim());
            }
          }
        } catch {
          // Ignore unreadable candidate and continue upward.
        }
      }
      const parent = dirname(dir);
      if (parent === dir) break;
      dir = parent;
    }
  }
  return (cachedVersion = FALLBACK_ENGINE_VERSION);
}
