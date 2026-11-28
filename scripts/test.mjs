import { spawn, execFileSync } from 'node:child_process';
import { readdirSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';

const args = process.argv.slice(2);
const agentEval = args.includes('--agent-eval'), e2e = args.includes('--e2e'), all = args.includes('--all'), suite = args.find(arg => arg.startsWith('--suite='))?.split('=')[1];
const unitFiles = () => readdirSync('tests').filter(name => /^\d\d-.+\.test\.ts$/.test(name) && (!suite || name.startsWith(suite.padStart(2, '0') + '-'))).sort().map(name => 'tests/' + name);
const e2eFiles = () => readdirSync('dist/tests/e2e').filter(name => name.endsWith('.test.js')).sort().map(name => 'dist/tests/e2e/' + name);
const files = all ? [...unitFiles(), ...e2eFiles()] : e2e ? e2eFiles() : unitFiles();
if (!files.length && !agentEval) throw new Error('No test files selected');
const childArgs = agentEval
  ? ['--import', 'tsx', 'scripts/evaluate-agent.ts', ...args.filter(arg => arg !== '--agent-eval')]
  : [...(e2e && !all ? [] : ['--import', 'tsx']), '--test', '--test-concurrency=2', ...files];
let url = process.env.EIGOS_TEST_DATABASE_URL, container;
try {
  if (!url) {
    container = 'eigos-test-' + randomUUID();
    const image = process.env.EIGOS_TEST_PGVECTOR === 'true' ? 'pgvector/pgvector:0.8.7-pg17' : 'postgres:17';
    execFileSync('docker', ['run', '--detach', '--rm', '--name', container, '--publish', '127.0.0.1::5432', '--env', 'POSTGRES_PASSWORD=synthetic-only', image], { stdio: 'ignore' });
    const address = execFileSync('docker', ['port', container, '5432/tcp'], { encoding: 'utf8' }).trim();
    url = `postgres://postgres:synthetic-only@${address}/postgres`;
  }
  const endpoint = new URL(url);
  if (endpoint.hostname !== '127.0.0.1' || endpoint.password !== 'synthetic-only') throw new Error('Tests require their loopback synthetic PostgreSQL database');
  const deadline = Date.now() + 60000;
  for (;;) {
    const client = new pg.Client({ connectionString: url, connectionTimeoutMillis: 1000 });
    client.on('error', () => {});
    try { await client.connect(); await client.end(); break; }
    catch (error) { await client.end().catch(() => {}); if (Date.now() >= deadline) throw error; await delay(100); }
  }
  process.exitCode = await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, childArgs, { stdio: 'inherit', env: { ...process.env, EIGOS_TEST_DATABASE_URL: url } });
    child.on('error', reject); child.on('exit', code => resolve(code ?? 1));
  });
} finally { if (container) execFileSync('docker', ['stop', container], { stdio: 'ignore' }); }
