// Count static source imports and re-exports, including ordinary imports that
// the compiler currently elides. Only explicit type-only references are exempt.
// Database.initialize() deliberately imports the schema at call time. This keeps
// the existing engine API without loading schema owners when Database loads.
import { dirname, join, relative, resolve, sep } from 'node:path';
import { API } from 'typescript/unstable/sync';
import { isExportDeclaration, isImportDeclaration, SyntaxKind } from 'typescript/unstable/ast';

// Each entry is one existing strongly connected component. It may shrink
// or split. Do not add files to these groups or join different groups.
const allowed = [
  [
    'bitemporal', 'candidate-bundles', 'change-feed', 'effects', 'follow-cursor', 'indexing',
    'kernel/client', 'kernel/plan', 'kernel/registry', 'kernel/routing', 'metadata',
    'object-set-compatibility', 'object-sets', 'objects', 'pipelines', 'process-automation',
    'release-evaluation', 'reviewed-dwell', 'scenario-metadata', 'scenario-store', 'time-series-sync',
  ],
  ['automation', 'workflow-evidence'],
  ['data-connections', 'parquet-input'],
  ['observation-interests', 'scheduled-actions'],
].map(group => new Set(group.map(name => join('packages', 'runtime', name + '.ts'))));

function onlyTypes(bindings) {
  return bindings?.elements?.length && bindings.elements.every(item => item.isTypeOnly);
}

function valueImport(statement) {
  if (isImportDeclaration(statement)) {
    const clause = statement.importClause;
    if (clause?.phaseModifier === SyntaxKind.TypeKeyword) return;
    if (!clause?.name && onlyTypes(clause?.namedBindings)) return;
  } else if (isExportDeclaration(statement)) {
    if (statement.isTypeOnly || onlyTypes(statement.exportClause)) return;
  } else return;
  return statement.moduleSpecifier?.text;
}

function importGraph() {
  const api = new API();
  try {
    const config = resolve('tsconfig.cycles.json');
    const project = api.updateSnapshot({ openProjects: [config] }).getProject(config);
    const files = project.rootFiles.map(file => relative(process.cwd(), file))
      .filter(file => !/\.d\.[cm]?ts$/.test(file));
    const graph = new Map(files.sort().map(file => [file, []]));
    if (!graph.has(join('packages', 'runtime', 'database.ts'))) throw new Error('Missing runtime Database');
    for (const [file, imports] of graph) {
      for (const statement of project.program.getSourceFile(resolve(file)).statements) {
        const specifier = valueImport(statement);
        if (!specifier?.startsWith('.')) continue;
        const path = join(dirname(file), specifier);
        const target = [path.replace(/\.([cm]?)js$/, '.$1ts'), path.replace(/\.jsx?$/, '.tsx'), path]
          .find(candidate => graph.has(candidate));
        if (target) imports.push(target);
      }
    }
    return graph;
  } finally {
    api.close();
  }
}

const graph = importGraph();
// Tarjan's algorithm groups files that can reach each other via static imports.
const stack = [], active = new Set(), index = new Map(), low = new Map(), cycles = [];
function visit(file) {
  index.set(file, index.size);
  low.set(file, index.get(file));
  stack.push(file);
  active.add(file);
  for (const target of graph.get(file)) {
    if (!index.has(target)) {
      visit(target);
      low.set(file, Math.min(low.get(file), low.get(target)));
    } else if (active.has(target)) {
      low.set(file, Math.min(low.get(file), index.get(target)));
    }
  }
  if (low.get(file) !== index.get(file)) return;
  const group = [];
  do {
    const member = stack.pop();
    active.delete(member);
    group.push(member);
  } while (group.at(-1) !== file);
  if (group.length > 1 || graph.get(file).includes(file)) cycles.push(group.sort());
}
for (const file of graph.keys()) if (!index.has(file)) visit(file);

cycles.sort((a, b) => b.length - a.length);
for (const group of cycles) {
  const names = group.map(file => file.replace('packages' + sep + 'runtime' + sep, '')).join(' ');
  console.log(group.length, names);
  if (!allowed.some(known => group.every(file => known.has(file)))) {
    console.error('Unexpected static import cycle:', names);
    process.exitCode = 1;
  }
}
console.log(`Largest static import cycle: ${cycles[0]?.length ?? 0} files (${graph.size} sources checked)`);
