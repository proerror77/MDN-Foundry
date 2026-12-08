#!/usr/bin/env node
/**
 * Layer 1 — Commercial Stripped Single-Bundle, V8 Bytecode (`.jsc`), & Node.js SEA Packager.
 *
 * Produces a hardened commercial distribution in `dist/commercial/` (leaving `pack:release`
 * and `dist/packs/` completely untouched):
 *   1. Bundles the Foundry engine (`apps/engine`, `apps/gateway`, `apps/worker`, `apps/indexer`,
 *      `packages/runtime`) into a single minified CJS bundle with `esbuild` (`minify: true`,
 *      `sourcemap: false`, `legalComments: 'none'`).
 *   2. Compiles the bundle into sourceless V8 bytecode (`bin/foundry-engine.jsc`, eager
 *      `--no-lazy --no-flush-bytecode`) paired with a tiny generic bytecode loader (`bin/foundry-engine`)
 *      so ZERO readable `.js` engine source files exist on customer disk.
 *   3. Generates a Node.js Single Executable Application (SEA) preparation blob
 *      (`sea/foundry-engine.sea.blob`) via `--experimental-sea-config` with `useCodeCache: true`,
 *      and automatically injects it into a standalone native executable (`bin/foundry-engine-sea`)
 *      when `postject` is available on the host.
 *   4. Minifies & mangles browser assets (`apps/ontology-workbench/*.js` & `workbench.css`)
 *      into `workbench/` with zero comments, zero source maps, and 100% preserved functionality.
 *   5. Post-pack audits BOTH the staging tree and the `.tar.gz` archive to guarantee zero
 *      `.d.ts`, `.ts`, `.map`, `.rs`, `*.test.*`, `*.spec.*`, `tests/`, `docs/`, native source
 *      archives, or readable engine `.js` source files.
 */
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  chmodSync,
  copyFileSync,
  existsSync,
  mkdtempSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join, relative, resolve } from 'node:path';
import { createRequire } from 'node:module';
import v8 from 'node:v8';
import vm from 'node:vm';

const BYTECODE_MAGIC = Buffer.from('MDNJSC01', 'ascii');
const SEA_SENTINEL_FUSE = 'NODE_SEA_FUSE_fce680ab2cc467b6e072b8b5df1996b2';

const PRESERVED_HTML_COMMENTS = new Set([
  '<!-- brand -->',
  '<!-- solution-style -->',
  '<!-- importmap -->',
  '<!-- solution-pages -->',
]);

function parseArgs(argv) {
  const opts = {
    outDir: resolve('dist/commercial'),
    mode: 'auto', // 'auto' | 'sea' | 'bytecode'
    skipTar: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--out-dir' && argv[i + 1]) {
      opts.outDir = resolve(argv[++i]);
    } else if (arg.startsWith('--out-dir=')) {
      opts.outDir = resolve(arg.slice('--out-dir='.length));
    } else if (arg === '--mode' && argv[i + 1]) {
      opts.mode = argv[++i];
    } else if (arg.startsWith('--mode=')) {
      opts.mode = arg.slice('--mode='.length);
    } else if (arg === '--skip-tar') {
      opts.skipTar = true;
    } else if (arg === '--help' || arg === '-h') {
      console.log('Usage: node scripts/pack-commercial.mjs [--out-dir <dir>] [--mode auto|sea|bytecode] [--skip-tar]');
      process.exit(0);
    }
  }
  if (!['auto', 'sea', 'bytecode'].includes(opts.mode)) {
    throw new Error(`Invalid --mode "${opts.mode}": expected auto, sea, or bytecode`);
  }
  return opts;
}

async function loadEsbuild() {
  try {
    return await import('esbuild');
  } catch {
    const require = createRequire(import.meta.url);
    const tsxPkg = require.resolve('tsx/package.json');
    const tsxRequire = createRequire(tsxPkg);
    return tsxRequire('esbuild');
  }
}

function sha256File(filePath) {
  return createHash('sha256').update(readFileSync(filePath)).digest('hex');
}

function findPostjectBin() {
  const envBin = process.env.FOUNDRY_POSTJECT_BIN?.trim();
  if (envBin && existsSync(envBin)) return envBin;
  const localBin = resolve('node_modules/.bin/postject');
  if (existsSync(localBin)) return localBin;
  try {
    const found = execFileSync(process.platform === 'win32' ? 'where' : 'which', ['postject'], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
    }).trim().split('\n')[0]?.trim();
    if (found && existsSync(found)) return found;
  } catch {
    // postject is optional; SEA preparation blob + V8 bytecode loader always succeed without it.
  }
  return null;
}

/**
 * Compiles a minified CJS bundle string into a sourceless V8 bytecode container (`MDNJSC01`).
 * Uses V8 `--no-lazy --no-flush-bytecode` so every inner function is eagerly compiled into
 * the cachedData payload and runs with a whitespace-only dummy source buffer (zero source text).
 */
function compileCjsToV8Bytecode(cjsSource) {
  v8.setFlagsFromString('--no-lazy');
  v8.setFlagsFromString('--no-flush-bytecode');
  const wrapped = `(function(exports,require,module,__filename,__dirname){\n${cjsSource}\n})`;
  const script = new vm.Script(wrapped, {
    filename: 'foundry-engine.jsc',
    produceCachedData: true,
  });
  const cachedData = script.createCachedData();
  if (!cachedData || cachedData.length === 0) {
    throw new Error('V8 failed to produce cached bytecode for Foundry engine bundle');
  }
  // Self-verify sourceless execution readiness (compile-only sanity check).
  const check = new vm.Script(' '.repeat(wrapped.length), {
    filename: 'foundry-engine.jsc',
    cachedData,
  });
  if (check.cachedDataRejected) {
    throw new Error('Generated V8 bytecode was rejected during sourceless sanity verification');
  }

  const header = Buffer.alloc(16);
  BYTECODE_MAGIC.copy(header, 0);
  header.writeUInt32BE(wrapped.length, 8);
  const digestPrefix = createHash('sha256').update(cachedData).digest().readUInt32BE(0);
  header.writeUInt32BE(digestPrefix, 12);
  return Buffer.concat([header, cachedData]);
}

function generateBytecodeRunnerSource() {
  // Generic V8 bytecode loader — contains zero Foundry engine or business logic.
  // Uses ESM syntax so Node 22+ executes it identically inside "type":"module" repos
  // and standalone distroless containers without package.json.
  return [
    '#!/usr/bin/env node',
    "import crypto from 'node:crypto';",
    "import fs from 'node:fs';",
    "import { createRequire } from 'node:module';",
    "import path from 'node:path';",
    "import { fileURLToPath } from 'node:url';",
    "import v8 from 'node:v8';",
    "import vm from 'node:vm';",
    "v8.setFlagsFromString('--no-lazy');",
    "v8.setFlagsFromString('--no-flush-bytecode');",
    'const __filename = fileURLToPath(import.meta.url);',
    'const __dirname = path.dirname(__filename);',
    "const jscPath = path.join(__dirname, 'foundry-engine.jsc');",
    'const raw = fs.readFileSync(jscPath);',
    "if (raw.length < 16 || raw.subarray(0, 8).toString('ascii') !== 'MDNJSC01') {",
    "  throw new Error('Invalid commercial bytecode container header');",
    '}',
    'const sourceLength = raw.readUInt32BE(8);',
    'const expectedTag = raw.readUInt32BE(12);',
    'const cachedData = raw.subarray(16);',
    "const actualTag = crypto.createHash('sha256').update(cachedData).digest().readUInt32BE(0);",
    'if (actualTag !== expectedTag) {',
    "  throw new Error('Commercial bytecode integrity check failed');",
    '}',
    "const script = new vm.Script(' '.repeat(sourceLength), { filename: jscPath, cachedData });",
    'if (script.cachedDataRejected) {',
    "  throw new Error('Commercial V8 bytecode rejected (Node.js runtime version mismatch: requires matching V8 ABI)');",
    '}',
    'const wrapper = script.runInThisContext();',
    'const mod = { exports: {} };',
    'wrapper(mod.exports, createRequire(jscPath), mod, jscPath, __dirname);',
    '',
  ].join('\n');
}

function minifyHtmlPreservingTokens(html) {
  return html
    .replace(/<!--[\s\S]*?-->/g, (comment) => (PRESERVED_HTML_COMMENTS.has(comment.trim()) ? comment.trim() : ''))
    .replace(/>\s+</g, '><')
    .trim();
}

async function bundleEngineCjs(esbuild) {
  // Wrapper around apps/engine.ts logic without top-level await so it compiles cleanly to CJS for SEA & V8 bytecode.
  const entrySource = `
import { foundryEnv } from './packages/core/env-compat.js';
import { loadInstallation } from './packages/runtime/installation.js';
import { manageInstallation } from './scripts/manage-installation.js';
import { startGateway } from './apps/gateway/start.js';
import { startWorker } from './apps/worker/start.js';
import { startIndexer } from './apps/indexer/start.js';

async function main() {
  const manifestPath = foundryEnv('SOLUTION_MANIFEST');
  if (!manifestPath) {
    throw new Error('Select an installed package with FOUNDRY_SOLUTION_MANIFEST (or legacy EIGOS_SOLUTION_MANIFEST)');
  }
  const installation = await loadInstallation(manifestPath);
  switch (process.argv[2]) {
    case 'gateway': await startGateway(installation); break;
    case 'worker': await startWorker(installation); break;
    case 'indexer': await startIndexer(installation); break;
    default: await manageInstallation(installation, process.argv.slice(2));
  }
}

main().catch((error) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
`;

  const result = await esbuild.build({
    stdin: {
      contents: entrySource,
      resolveDir: process.cwd(),
      sourcefile: 'commercial-engine-entry.ts',
      loader: 'ts',
    },
    bundle: true,
    platform: 'node',
    target: 'node22',
    format: 'cjs',
    minify: true,
    sourcemap: false,
    legalComments: 'none',
    treeShaking: true,
    external: ['pg-native'],
    logOverride: {
      'empty-import-meta': 'silent',
    },
    define: {
      'process.env.FOUNDRY_COMMERCIAL_BUILD': '"1"',
    },
    write: false,
    metafile: true,
  });

  const output = result.outputFiles?.[0];
  if (!output) throw new Error('esbuild produced no output for commercial engine bundle');
  return {
    code: output.text,
    bytes: output.contents.length,
    inputs: Object.keys(result.metafile?.inputs ?? {}).length,
  };
}

async function minifyWorkbenchAssets(esbuild, targetDir) {
  const srcDir = resolve('apps/ontology-workbench');
  mkdirSync(targetDir, { recursive: true });
  const entries = readdirSync(srcDir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name));
  const stats = { files: 0, sourceBytes: 0, outputBytes: 0 };

  for (const entry of entries) {
    if (!entry.isFile()) continue;
    const srcPath = join(srcDir, entry.name);
    const outPath = join(targetDir, entry.name);
    const raw = readFileSync(srcPath, 'utf8');
    stats.sourceBytes += Buffer.byteLength(raw, 'utf8');

    let processed;
    if (entry.name.endsWith('.js')) {
      const transformed = await esbuild.transform(raw, {
        loader: 'js',
        minify: true,
        legalComments: 'none',
        sourcemap: false,
        target: 'es2022',
      });
      processed = transformed.code;
    } else if (entry.name.endsWith('.css')) {
      const transformed = await esbuild.transform(raw, {
        loader: 'css',
        minify: true,
        legalComments: 'none',
        sourcemap: false,
      });
      processed = transformed.code;
    } else if (entry.name.endsWith('.html')) {
      processed = minifyHtmlPreservingTokens(raw);
    } else {
      continue;
    }

    writeFileSync(outPath, processed, 'utf8');
    stats.outputBytes += Buffer.byteLength(processed, 'utf8');
    stats.files += 1;
  }

  return stats;
}

function buildNodeSeaBlob(cjsCode, seaDir) {
  mkdirSync(seaDir, { recursive: true });
  const tempDir = mkdtempSync(join(tmpdir(), 'foundry-sea-build-'));
  try {
    const tempEntry = join(tempDir, 'engine.cjs');
    const tempConfig = join(tempDir, 'sea-config.json');
    const blobPath = join(seaDir, 'foundry-engine.sea.blob');

    writeFileSync(tempEntry, cjsCode, 'utf8');
    const seaConfig = {
      main: tempEntry,
      output: blobPath,
      disableExperimentalSEAWarning: true,
      useSnapshot: false,
      useCodeCache: true,
    };
    writeFileSync(tempConfig, JSON.stringify(seaConfig, null, 2) + '\n', 'utf8');

    execFileSync(process.execPath, ['--experimental-sea-config', tempConfig], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    if (!existsSync(blobPath) || statSync(blobPath).size === 0) {
      throw new Error('Node.js SEA config did not produce foundry-engine.sea.blob');
    }

    // Store sanitized reproducible metadata (without temp host paths).
    writeFileSync(
      join(seaDir, 'sea-metadata.json'),
      JSON.stringify(
        {
          format: 'node-sea-v1',
          nodeVersion: process.version,
          platform: process.platform,
          arch: process.arch,
          useCodeCache: true,
          useSnapshot: false,
          sentinelFuse: SEA_SENTINEL_FUSE,
          blobSha256: sha256File(blobPath),
          blobBytes: statSync(blobPath).size,
        },
        null,
        2,
      ) + '\n',
      'utf8',
    );

    return blobPath;
  } finally {
    rmSync(tempDir, { recursive: true, force: true });
  }
}

function injectSeaBinaryIfAvailable(blobPath, binDir, mode) {
  if (mode === 'bytecode') return null;
  const postjectBin = findPostjectBin();
  if (!postjectBin) {
    if (mode === 'sea') {
      throw new Error('Requested --mode=sea but postject was not found (set FOUNDRY_POSTJECT_BIN or install postject)');
    }
    return null;
  }

  const seaBinName = process.platform === 'win32' ? 'foundry-engine-sea.exe' : 'foundry-engine-sea';
  const seaBinPath = join(binDir, seaBinName);
  copyFileSync(process.execPath, seaBinPath);
  chmodSync(seaBinPath, 0o755);

  if (process.platform === 'darwin') {
    execFileSync('codesign', ['--remove-signature', seaBinPath], { stdio: ['ignore', 'pipe', 'pipe'] });
  }

  const postjectArgs = [
    seaBinPath,
    'NODE_SEA_BLOB',
    blobPath,
    '--sentinel-fuse',
    SEA_SENTINEL_FUSE,
  ];
  if (process.platform === 'darwin') {
    postjectArgs.push('--macho-segment-name', 'NODE_SEA');
  }
  execFileSync(postjectBin, postjectArgs, { stdio: ['ignore', 'pipe', 'pipe'] });

  if (process.platform === 'darwin') {
    execFileSync('codesign', ['--sign', '-', seaBinPath], { stdio: ['ignore', 'pipe', 'pipe'] });
  }

  return seaBinPath;
}

function listFilesRecursive(rootDir) {
  const files = [];
  const walk = (dir) => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const full = join(dir, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (entry.isFile()) files.push(relative(rootDir, full).replaceAll('\\', '/'));
    }
  };
  walk(rootDir);
  return files.sort();
}

function isForbiddenCommercialEntry(relPath) {
  const normalized = relPath.replace(/^\.\//, '').replaceAll('\\', '/');
  const base = basename(normalized);
  if (normalized.endsWith('.d.ts') || normalized.endsWith('.ts') || normalized.endsWith('.mts') || normalized.endsWith('.cts')) {
    return 'TypeScript source or declaration file';
  }
  if (normalized.endsWith('.map')) return 'source map file';
  if (normalized.endsWith('.rs') || base === 'Cargo.toml' || base === 'Cargo.lock') return 'Rust source file';
  if (normalized.includes('.test.') || normalized.includes('.spec.')) return 'test file';
  if (normalized.startsWith('tests/') || normalized.startsWith('docs/') || normalized.startsWith('kernel/') || normalized.startsWith('function-host/')) {
    return 'non-commercial repository directory';
  }
  if (base.startsWith('mdn-foundry-native-src-')) return 'native source archive';
  if (base === 'README.md') return 'developer README';
  if (/\.(js|mjs|cjs)$/.test(normalized) && !normalized.startsWith('workbench/')) {
    return 'readable JavaScript engine source outside workbench/';
  }
  return null;
}

export function auditCommercialEntries(entries) {
  const violations = [];
  for (const entry of entries) {
    const reason = isForbiddenCommercialEntry(entry);
    if (reason) violations.push({ path: entry, reason });
  }
  return {
    checkedFiles: entries.length,
    forbiddenFiles: violations.length,
    violations,
  };
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const pkg = JSON.parse(readFileSync(resolve('package.json'), 'utf8'));
  const esbuild = await loadEsbuild();

  const stageDir = join(opts.outDir, 'stage');
  const binDir = join(stageDir, 'bin');
  const seaDir = join(stageDir, 'sea');
  const workbenchDir = join(stageDir, 'workbench');

  rmSync(opts.outDir, { recursive: true, force: true });
  mkdirSync(binDir, { recursive: true });
  mkdirSync(seaDir, { recursive: true });

  // 1. Bundle engine with esbuild (in memory; never written as plaintext .js to output).
  const bundled = await bundleEngineCjs(esbuild);

  // 2. Compile to sourceless V8 bytecode (.jsc) + minimal generic runner.
  const bytecode = compileCjsToV8Bytecode(bundled.code);
  const bytecodePath = join(binDir, 'foundry-engine.jsc');
  writeFileSync(bytecodePath, bytecode);
  const runnerPath = join(binDir, 'foundry-engine');
  writeFileSync(runnerPath, generateBytecodeRunnerSource(), { mode: 0o755 });
  chmodSync(runnerPath, 0o755);

  // 3. Build Node.js SEA preparation blob with V8 code cache (+ native binary if postject available).
  const seaBlobPath = buildNodeSeaBlob(bundled.code, seaDir);
  const seaBinPath = injectSeaBinaryIfAvailable(seaBlobPath, binDir, opts.mode);

  // 4. Minify & mangle Workbench browser assets.
  const workbenchStats = await minifyWorkbenchAssets(esbuild, workbenchDir);

  // 5. Write deterministic commercial implementation digest & LICENSE.
  const implHash = createHash('sha256');
  implHash.update('foundry-commercial-v1\0');
  implHash.update(readFileSync(bytecodePath));
  for (const file of listFilesRecursive(workbenchDir)) {
    implHash.update(file).update('\0').update(readFileSync(join(workbenchDir, file))).update('\0');
  }
  const implementationDigest = implHash.digest('hex');
  writeFileSync(join(stageDir, 'implementation.json'), JSON.stringify({ digest: implementationDigest }, null, 2) + '\n');
  copyFileSync(resolve('LICENSE'), join(stageDir, 'LICENSE'));

  // 6. Audit staging directory for zero forbidden artifacts.
  const stageFiles = listFilesRecursive(stageDir);
  const stageAudit = auditCommercialEntries(stageFiles);
  if (stageAudit.forbiddenFiles > 0) {
    throw new Error(`Commercial pack audit failed: ${JSON.stringify(stageAudit.violations)}`);
  }

  // 7. Pack tar.gz archive and audit archive entries.
  const archiveName = `mdn-foundry-commercial-${pkg.version}.tar.gz`;
  const archivePath = join(opts.outDir, archiveName);
  let archiveSha256 = null;
  let archiveAudit = null;
  if (!opts.skipTar) {
    execFileSync('tar', ['-czf', archivePath, '-C', stageDir, '.'], { stdio: ['ignore', 'pipe', 'pipe'] });
    const tarEntries = execFileSync('tar', ['-tzf', archivePath], { encoding: 'utf8' })
      .split('\n')
      .map(line => line.trim())
      .filter(line => line && !line.endsWith('/'));
    archiveAudit = auditCommercialEntries(tarEntries);
    if (archiveAudit.forbiddenFiles > 0) {
      throw new Error(`Commercial tarball audit failed: ${JSON.stringify(archiveAudit.violations)}`);
    }
    archiveSha256 = sha256File(archivePath);
  }

  const artifacts = {};
  for (const rel of stageFiles) {
    artifacts[rel] = {
      sha256: sha256File(join(stageDir, rel)),
      bytes: statSync(join(stageDir, rel)).size,
    };
  }

  let gitCommit = null;
  try {
    gitCommit = execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim();
  } catch {
    // Non-git build context.
  }

  const manifest = {
    format: 'mdn-foundry-commercial-pack-v1',
    name: pkg.name,
    version: pkg.version,
    sourceCommit: gitCommit,
    nodeVersion: process.version,
    platform: process.platform,
    arch: process.arch,
    packagingMode: seaBinPath ? 'sea+v8-bytecode' : 'v8-bytecode+sea-blob',
    implementationDigest,
    entrypoint: seaBinPath ? `bin/${basename(seaBinPath)}` : 'bin/foundry-engine',
    engineBundle: {
      bundledModules: bundled.inputs,
      minifiedCjsBytes: bundled.bytes,
      bytecodeBytes: bytecode.length,
      seaBlobBytes: statSync(seaBlobPath).size,
      nativeSeaBinary: seaBinPath ? `bin/${basename(seaBinPath)}` : null,
      readableEngineJsFiles: 0,
    },
    workbench: workbenchStats,
    audit: {
      stage: stageAudit,
      archive: archiveAudit,
    },
    archive: archiveSha256 ? { file: archiveName, sha256: archiveSha256, bytes: statSync(archivePath).size } : null,
    artifacts,
  };

  writeFileSync(join(opts.outDir, 'commercial-manifest.json'), JSON.stringify(manifest, null, 2) + '\n');
  console.log(JSON.stringify({
    ok: true,
    outDir: opts.outDir,
    packagingMode: manifest.packagingMode,
    entrypoint: manifest.entrypoint,
    bytecodeBytes: manifest.engineBundle.bytecodeBytes,
    seaBlobBytes: manifest.engineBundle.seaBlobBytes,
    workbenchFiles: workbenchStats.files,
    workbenchRatio: Number((workbenchStats.outputBytes / Math.max(1, workbenchStats.sourceBytes)).toFixed(3)),
    forbiddenFiles: stageAudit.forbiddenFiles,
    archive: manifest.archive?.file ?? null,
  }, null, 2));
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('pack-commercial.mjs')) {
  main().catch((error) => {
    console.error(error instanceof Error ? error.stack ?? error.message : String(error));
    process.exitCode = 1;
  });
}
