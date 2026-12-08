import { createHash } from 'node:crypto';
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

let cached: string | undefined;

/** Pure UI/browser assets (CSS, HTML, workbench frontend) do not affect Ontology runtime semantics. */
export function isRuntimeImplementationPath(relativePath: string): boolean {
  const normalized = relativePath.replaceAll('\\', '/');
  if (normalized.startsWith('apps/workbench/')) return false;
  return /\.(ts|json|js)$/.test(normalized);
}

/** Computes the runtime implementation digest for a workspace root directory. */
export function computeImplementationDigest(root: string): string {
  const paths: string[] = ['package.json', 'package-lock.json', 'tsconfig.json'];
  const visit = (path: string) => {
    if (!existsSync(path)) return;
    for (const entry of readdirSync(path, { withFileTypes: true })) {
      const child = join(path, entry.name);
      if (entry.isDirectory()) visit(child);
      else {
        const rel = relative(root, child);
        if (isRuntimeImplementationPath(rel)) paths.push(rel);
      }
    }
  };
  visit(join(root, 'apps'));
  visit(join(root, 'packages'));
  const hash = createHash('sha256');
  for (const path of paths.sort()) {
    hash.update(path);
    hash.update('\0');
    hash.update(readFileSync(join(root, path)));
    hash.update('\0');
  }
  return hash.digest('hex');
}

/** Identity of the shipped runtime implementation inputs, identical in source and built execution. */
export function implementationDigest(): string {
  if (cached) return cached;
  const envDigest = process.env.FOUNDRY_IMPLEMENTATION_DIGEST?.trim();
  if (envDigest && /^[a-f0-9]{64}$/i.test(envDigest)) return cached = envDigest.toLowerCase();
  const candidates: string[] = [];
  try {
    if (typeof import.meta !== 'undefined' && typeof import.meta.url === 'string' && import.meta.url) {
      candidates.push(fileURLToPath(new URL('../../', import.meta.url)));
    }
  } catch {
    // Bundled CJS / Node SEA runtime without file-backed import.meta.url.
  }
  if (process.argv[1]) {
    candidates.push(dirname(process.argv[1]), dirname(dirname(process.argv[1])));
  }
  candidates.push(dirname(process.execPath), dirname(dirname(process.execPath)), process.cwd());
  for (const dir of candidates) {
    const artifact = join(dir, 'implementation.json');
    if (existsSync(artifact)) return cached = JSON.parse(readFileSync(artifact, 'utf8')).digest as string;
  }
  let root = candidates[0] ?? process.cwd();
  if (!existsSync(join(root, 'package.json'))) root = dirname(root);
  return cached = computeImplementationDigest(root);
}
