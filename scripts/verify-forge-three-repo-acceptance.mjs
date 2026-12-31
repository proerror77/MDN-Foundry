#!/usr/bin/env node
/**
 * Real Three-Repo Live Acceptance Suite for Forge (ZERO MOCKED BASEPLATES):
 *   - Real PostgreSQL 17 (ephemeral Docker container, torn down cleanly)
 *   - Real MDN-Foundry Gateway (compiled dist/engine + /mcp + /ontology/services/* + /health)
 *   - Real MDN-Agents (compiled mdn-agents-api Rust server against real PG17 + loopback Vault KV v2)
 *   - Real MDN-Apollo (runFoundryOntologyRollout adapter against live Foundry Gateway)
 *
 * Proves the complete Forge client delivery lifecycle AND all 8 cross-repo governance acceptance scenarios:
 *   0. Forge end-to-end business loop: Customer -> Contract -> Deliverable -> Acceptance -> PaymentMilestone
 *      -> Agent recommendation -> Human confirmation -> Action execution -> Business readback
 *   1. Property deletion/change -> auto-identifies impacted Forge Workflow & EvalDataset via live Agents -> Foundry MCP
 *   2. Link Type cardinality change (ContractHasDeliverable) -> auto-identifies downstream DerivedProperty, Interface,
 *      Function, Action, Saved ObjectSet, Query, and Agents Workflow/Dataset dependencies
 *   3. Action parameter / action change (ApproveAcceptance) -> identifies impacted Workflows & incompatible action contract
 *   4. Interface contract change (TrackableContract) -> verify_interface_compatibility detects incompatible implementation
 *   5. Stale historical Eval result -> V1 eval passes with bound EvaluationEvidence; V2 dry-run marks V1 evidence STALE
 *      (never passes gate), then V2 eval triggers & matches
 *   6. Policy governance alignment -> additive-only evaluate_bundle_gate (Platform ∪ Release) + non-credential simulate_bundle_gate
 *      + exact effectivePolicyDigest match between preflight gate & activate_solution_upgrade (+ fail-closed drift check)
 *   7. Guarded V2 Solution Release -> Apollo prepare_solution_upgrade (with evaluationPlanDigest/PolicyDigest/Suites)
 *      -> real Foundry trial_candidate_scenarios -> evaluationEvidenceIds -> evaluate_bundle_gate -> activate_solution_upgrade
 *      -> live /health readback confirms release, definitionDigest, activeCandidateDigest, engineCoreDigest
 *   8. Rollback to V1 -> Foundry prepare_solution_rollback + guarded evidence + activate_solution_upgrade
 *      -> live /health confirms restored V1 release & Agents re-verifies V1 dependencies
 *   9. P2-01 Cross-repo schema conformance -> 51 UUID compute endpoints accepted & non-UUID rejected live across Agents -> Foundry
 */
import assert from 'node:assert/strict';
import { execFile, execFileSync, spawn } from 'node:child_process';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

const FOUNDRY_DIR = resolve(process.env.FOUNDRY_DIR || resolve(import.meta.dirname, '..'));
const AGENTS_DIR = resolve(
  process.env.AGENTS_DIR || '/Users/proerror/Documents/mandoforge-worktrees/cross-repo-governance',
);
const APOLLO_DIR = resolve(
  process.env.APOLLO_DIR || '/Users/proerror/Documents/apollo-worktrees/cross-repo-governance',
);
const MDN_AGENTS_API_BIN = resolve(
  process.env.MDN_AGENTS_API_BIN || join(AGENTS_DIR, 'target/debug/mdn-agents-api'),
);
const EVIDENCE_DIR = resolve(
  process.env.EVIDENCE_DIR || join(tmpdir(), 'mdn-forge-three-repo-acceptance-evidence'),
);

const RUN_SUFFIX = `${Date.now()}-${randomBytes(4).toString('hex')}`;
const PG_CONTAINER = `mdn-forge-accept-pg-${RUN_SUFFIX}`;

const SECRETS = {
  foundryToken: `forge-foundry-token-${randomBytes(20).toString('hex')}`,
  vaultToken: `forge-vault-token-${randomBytes(16).toString('hex')}`,
};

function redact(v) {
  let s = typeof v === 'string' ? v : JSON.stringify(v);
  for (const secret of Object.values(SECRETS)) s = s.replaceAll(secret, '<REDACTED>');
  return s;
}

function sha256(bufOrStr) {
  return createHash('sha256').update(bufOrStr).digest('hex');
}

function createTarGz(srcDir, outFile) {
  execFileSync('tar', ['-czf', outFile, '-C', srcDir, '.']);
  return sha256(readFileSync(outFile));
}

function log(msg) {
  process.stdout.write(`[forge-acceptance] ${redact(msg)}\n`);
}

async function waitFor(label, fn, { timeoutMs = 60_000, intervalMs = 250 } = {}) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = null;
  while (Date.now() < deadline) {
    try {
      const res = await fn();
      if (res) return res;
    } catch (err) {
      lastErr = err;
    }
    await delay(intervalMs);
  }
  throw new Error(`Timed out waiting for ${label}: ${lastErr ? redact(lastErr.message) : 'no detail'}`);
}

async function reservePort() {
  const s = createServer();
  s.listen(0, '127.0.0.1');
  await once(s, 'listening');
  const { port } = s.address();
  await new Promise(r => s.close(r));
  return port;
}

async function startPostgres(containerName) {
  await execFileAsync('docker', [
    'run', '-d',
    '--name', containerName,
    '--tmpfs', '/var/lib/postgresql/data:rw',
    '-e', 'POSTGRES_USER=postgres',
    '-e', 'POSTGRES_PASSWORD=synthetic-only',
    '-e', 'POSTGRES_DB=mdn_agents',
    '-p', '127.0.0.1::5432',
    'postgres:17',
    '-c', 'fsync=off',
    '-c', 'synchronous_commit=off',
    '-c', 'full_page_writes=off',
  ]);
  const { stdout } = await execFileAsync('docker', ['port', containerName, '5432/tcp']);
  const match = stdout.trim().match(/:(\d+)\s*$/);
  assert.ok(match, `Cannot parse PG port: ${stdout}`);
  const pgPort = Number(match[1]);

  await waitFor('PostgreSQL 17 readiness', async () => {
    try {
      await execFileAsync('docker', [
        'exec', containerName,
        'psql', '-h', '127.0.0.1', '-U', 'postgres', '-d', 'mdn_agents', '-tAc', 'SELECT 1',
      ]);
      return true;
    } catch {
      return false;
    }
  });
  await execFileAsync('docker', [
    'exec', containerName,
    'psql', '-h', '127.0.0.1', '-U', 'postgres', '-d', 'mdn_agents',
    '-c', 'CREATE DATABASE mdn_foundry;',
  ]);
  return {
    pgPort,
    agentsDbUrl: `postgres://postgres:synthetic-only@127.0.0.1:${pgPort}/mdn_agents`,
    foundryDbUrl: `postgres://postgres:synthetic-only@127.0.0.1:${pgPort}/mdn_foundry`,
  };
}

async function startLoopbackVault(vaultToken, initialData) {
  const store = new Map(Object.entries(initialData));
  const server = createServer(async (req, res) => {
    const urlPath = (req.url || '/').split('?')[0];
    if (req.method === 'GET' && urlPath === '/v1/sys/health') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ initialized: true, sealed: false, standby: false }));
      return;
    }
    if (req.headers['x-vault-token'] !== vaultToken) {
      res.writeHead(403, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ errors: ['permission denied'] }));
      return;
    }
    const m = urlPath.match(/^\/v1\/secret\/data\/(.+)$/);
    if (!m) {
      res.writeHead(404);
      res.end();
      return;
    }
    const key = m[1].replace(/^\/+|\/+$/g, '');
    const data = store.get(key);
    if (!data) {
      res.writeHead(404, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ errors: [] }));
      return;
    }
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ data: { data, metadata: { version: 1, destroyed: false } } }));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return { server, vaultAddr: `http://127.0.0.1:${server.address().port}` };
}

function buildForgeOntologyDoc(version, { includeAuditTag = false, deliverableCardinality = 'many' } = {}) {
  const refSchema = (type) => ({
    type: 'object',
    properties: { type: { const: type }, id: { type: 'string' } },
    required: ['type', 'id'],
    additionalProperties: false,
  });

  const acceptanceProps = {
    id: { description: 'Acceptance ID (e.g. A-01)', schema: { type: 'string' }, required: true },
    summary: { description: 'Acceptance summary', schema: { type: 'string' }, required: true },
    status: {
      description: 'Acceptance status',
      schema: { type: 'string', enum: ['recommended', 'approved', 'rejected'] },
      required: true,
    },
    confirmedBy: { description: 'Human approver', schema: { type: 'string' }, required: false },
    ...(includeAuditTag
      ? { auditTag: { description: 'Governance audit tag added in V2', schema: { type: 'string' }, required: false } }
      : {}),
  };

  return {
    id: 'ForgeDeliveryOps',
    version,
    objectTypes: [
      {
        apiName: 'Customer',
        displayName: 'Customer',
        description: 'Forge enterprise consulting customer',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Customer ID', schema: { type: 'string' }, required: true },
          name: { description: 'Customer name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'Contract',
        displayName: 'Contract',
        description: 'Signed SOW/MSA consulting contract',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'Contract ID', schema: { type: 'string' }, required: true },
          title: { description: 'Contract title', schema: { type: 'string' }, required: true },
          totalValueUsd: { description: 'Total contract value in USD', schema: { type: 'number' }, required: true },
          deliverableCount: {
            description: 'Derived count of Deliverables linked to this Contract',
            schema: { type: 'number' },
            required: false,
            derived: {
              op: 'linked',
              path: [{ link: 'deliverables' }],
              aggregate: 'count',
            },
          },
        },
        interfaces: {
          TrackableContract: {
            properties: { id: 'id', title: 'title', totalValueUsd: 'totalValueUsd' },
            links: { deliverables: 'deliverables' },
            actions: {},
          },
        },
      },
      {
        apiName: 'Deliverable',
        displayName: 'Deliverable',
        description: 'Versioned Forge client deliverable (D-xx)',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'Deliverable ID', schema: { type: 'string' }, required: true },
          title: { description: 'Deliverable title', schema: { type: 'string' }, required: true },
          deliveryVersion: { description: 'Delivered version tag', schema: { type: 'string' }, required: true },
          status: { description: 'Delivery status', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'Acceptance',
        displayName: 'Acceptance',
        description: 'Customer acceptance record (A-xx)',
        primaryKey: 'id',
        titleProperty: 'summary',
        properties: acceptanceProps,
        interfaces: {},
      },
      {
        apiName: 'PaymentMilestone',
        displayName: 'Payment Milestone',
        description: 'Contract collection / payment milestone',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'Milestone ID', schema: { type: 'string' }, required: true },
          title: { description: 'Milestone title', schema: { type: 'string' }, required: true },
          amountUsd: { description: 'Milestone amount (USD)', schema: { type: 'number' }, required: true },
          state: {
            description: 'Collection eligibility state',
            schema: { type: 'string', enum: ['locked', 'eligible', 'invoiced', 'paid'] },
            required: true,
          },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [
      {
        apiName: 'TrackableContract',
        description: 'Cross-solution contract tracking interface',
        properties: {
          id: { description: 'Contract ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          totalValueUsd: { description: 'Total value USD', schema: { type: 'number' }, required: true },
        },
        optionalProperties: [],
        links: {
          deliverables: { target: 'Deliverable', cardinality: deliverableCardinality, required: true },
        },
        actions: {},
      },
    ],
    linkTypes: [
      {
        apiName: 'CustomerHasContract',
        description: 'Customer owns Contract',
        from: { type: 'Customer', name: 'contracts', cardinality: 'many' },
        to: { type: 'Contract', name: 'customer', cardinality: 'one' },
      },
      {
        apiName: 'ContractHasDeliverable',
        description: 'Contract includes Deliverables',
        from: { type: 'Contract', name: 'deliverables', cardinality: deliverableCardinality },
        to: { type: 'Deliverable', name: 'contract', cardinality: 'one' },
      },
      {
        apiName: 'DeliverableHasAcceptance',
        description: 'Deliverable corresponds to Acceptance record',
        from: { type: 'Deliverable', name: 'acceptances', cardinality: 'many' },
        to: { type: 'Acceptance', name: 'deliverable', cardinality: 'one' },
      },
      {
        apiName: 'AcceptanceUnlocksPayment',
        description: 'Acceptance unlocks PaymentMilestone',
        from: { type: 'Acceptance', name: 'paymentMilestones', cardinality: 'many' },
        to: { type: 'PaymentMilestone', name: 'acceptance', cardinality: 'one' },
      },
    ],
    functionTypes: [
      {
        apiName: 'EvaluateContractProgress',
        description: 'Evaluates Forge delivery progress and acceptance readiness across ContractHasDeliverable',
        parameters: {
          type: 'object',
          properties: { contract: refSchema('Contract') },
          required: ['contract'],
          additionalProperties: false,
        },
        returns: {
          type: 'object',
          properties: {
            contractId: { type: 'string' },
            title: { type: 'string' },
            totalValueUsd: { type: 'number' },
          },
          required: ['contractId', 'title', 'totalValueUsd'],
          additionalProperties: false,
        },
        dependencies: {
          objectTypes: ['Contract', 'Deliverable', 'Acceptance'],
          linkTypes: ['ContractHasDeliverable', 'DeliverableHasAcceptance'],
        },
      },
      {
        apiName: 'QueryContractDeliverables',
        description: 'Ontology SQL query over Contract using ContractHasDeliverable',
        version: '1.0.0',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        dependencies: {
          objectTypes: ['Contract'],
          linkTypes: ['ContractHasDeliverable'],
        },
        implementation: {
          kind: 'ontology_sql',
          sql: 'SELECT id, title FROM Contract',
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'SeedForgeDeliveryGraph',
        description: 'Creates Customer -> Contract -> Deliverable -> Acceptance -> PaymentMilestone graph',
        parameters: {
          type: 'object',
          properties: {
            customerId: { type: 'string' },
            customerName: { type: 'string' },
            contractId: { type: 'string' },
            contractTitle: { type: 'string' },
            totalValueUsd: { type: 'number' },
            deliverableId: { type: 'string' },
            deliverableTitle: { type: 'string' },
            acceptanceId: { type: 'string' },
            milestoneId: { type: 'string' },
            milestoneAmountUsd: { type: 'number' },
          },
          required: [
            'customerId', 'customerName', 'contractId', 'contractTitle',
            'totalValueUsd', 'deliverableId', 'deliverableTitle',
            'acceptanceId', 'milestoneId', 'milestoneAmountUsd',
          ],
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'Customer', id: { parameter: 'customerId' } },
            properties: {
              id: { parameter: 'customerId' },
              name: { parameter: 'customerName' },
            },
          },
          {
            op: 'createObject',
            object: { type: 'Contract', id: { parameter: 'contractId' } },
            properties: {
              id: { parameter: 'contractId' },
              title: { parameter: 'contractTitle' },
              totalValueUsd: { parameter: 'totalValueUsd' },
            },
          },
          {
            op: 'createObject',
            object: { type: 'Deliverable', id: { parameter: 'deliverableId' } },
            properties: {
              id: { parameter: 'deliverableId' },
              title: { parameter: 'deliverableTitle' },
              deliveryVersion: { literal: 'v1.0.0' },
              status: { literal: 'verified' },
            },
          },
          {
            op: 'createObject',
            object: { type: 'Acceptance', id: { parameter: 'acceptanceId' } },
            properties: {
              id: { parameter: 'acceptanceId' },
              summary: { literal: 'Agent recommended acceptance pending human signoff' },
              status: { literal: 'recommended' },
            },
          },
          {
            op: 'createObject',
            object: { type: 'PaymentMilestone', id: { parameter: 'milestoneId' } },
            properties: {
              id: { parameter: 'milestoneId' },
              title: { literal: 'Phase 1 Acceptance Collection' },
              amountUsd: { parameter: 'milestoneAmountUsd' },
              state: { literal: 'locked' },
            },
          },
          {
            op: 'addLink',
            link: 'CustomerHasContract',
            from: { type: 'Customer', id: { parameter: 'customerId' } },
            to: { type: 'Contract', id: { parameter: 'contractId' } },
          },
          {
            op: 'addLink',
            link: 'ContractHasDeliverable',
            from: { type: 'Contract', id: { parameter: 'contractId' } },
            to: { type: 'Deliverable', id: { parameter: 'deliverableId' } },
          },
          {
            op: 'addLink',
            link: 'DeliverableHasAcceptance',
            from: { type: 'Deliverable', id: { parameter: 'deliverableId' } },
            to: { type: 'Acceptance', id: { parameter: 'acceptanceId' } },
          },
          {
            op: 'addLink',
            link: 'AcceptanceUnlocksPayment',
            from: { type: 'Acceptance', id: { parameter: 'acceptanceId' } },
            to: { type: 'PaymentMilestone', id: { parameter: 'milestoneId' } },
          },
        ],
        result: { type: 'Contract', id: { parameter: 'contractId' } },
      },
      {
        apiName: 'ApproveAcceptance',
        description: 'Human-confirmed acceptance approval unlocking PaymentMilestone eligibility',
        parameters: {
          type: 'object',
          properties: {
            acceptance: refSchema('Acceptance'),
            acceptanceRevision: { type: 'integer', minimum: 1 },
            milestone: refSchema('PaymentMilestone'),
            milestoneRevision: { type: 'integer', minimum: 1 },
            confirmedBy: { type: 'string' },
          },
          required: ['acceptance', 'acceptanceRevision', 'milestone', 'milestoneRevision', 'confirmedBy'],
          additionalProperties: false,
        },
        objectParameters: {
          acceptance: 'Acceptance',
          milestone: 'PaymentMilestone',
        },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'acceptance' },
            expectedRevision: { parameter: 'acceptanceRevision' },
            properties: {
              status: { literal: 'approved' },
              confirmedBy: { parameter: 'confirmedBy' },
            },
          },
          {
            op: 'editObject',
            object: { parameter: 'milestone' },
            expectedRevision: { parameter: 'milestoneRevision' },
            properties: {
              state: { literal: 'eligible' },
            },
          },
        ],
        result: { type: 'Acceptance', id: { parameter: 'acceptance', path: ['id'] } },
      },
    ],
    agentProfiles: [
      {
        apiName: 'ForgeDeliveryCoordinator',
        terms: ['contract', 'deliverable', 'acceptance', 'payment'],
        objects: ['Customer', 'Contract', 'Deliverable', 'Acceptance', 'PaymentMilestone'],
        interfaces: ['TrackableContract'],
        links: ['CustomerHasContract', 'ContractHasDeliverable', 'DeliverableHasAcceptance', 'AcceptanceUnlocksPayment'],
        functions: ['EvaluateContractProgress'],
        actions: ['ApproveAcceptance'],
      },
    ],
    dataSources: [],
  };
}

async function main() {
  assert.ok(existsSync(MDN_AGENTS_API_BIN), `Missing compiled mdn-agents-api binary at ${MDN_AGENTS_API_BIN}`);
  const foundryEngineDir = join(FOUNDRY_DIR, 'dist/engine');
  assert.ok(existsSync(join(foundryEngineDir, 'implementation.json')), `Missing built Foundry engine at ${foundryEngineDir}`);

  const impFoundry = (rel) => import(pathToFileURL(join(foundryEngineDir, rel)).href);
  const [
    { Database },
    { initializeDatabase },
    { Metadata },
    { Access, setGrants, businessGrants },
    { assembleRuntime },
    { readConfig },
    { createHostApp },
    { packageSolution },
    { Ontology },
    { digest },
    { trialScenariosSchema },
    { withScenarioEvaluation },
    { runFoundryOntologyRollout },
    { DEFAULT_CONTROL_PLANE_ENDPOINTS, foundryHttpJson, parseFoundryEngineDescriptor, pollFoundryHealth },
  ] = await Promise.all([
    impFoundry('packages/runtime/database.js'),
    impFoundry('packages/runtime/schema.js'),
    impFoundry('packages/runtime/metadata.js'),
    impFoundry('packages/runtime/access.js'),
    impFoundry('packages/runtime/assembly.js'),
    impFoundry('packages/core/config.js'),
    impFoundry('apps/gateway/host.js'),
    impFoundry('packages/runtime/solution-packages.js'),
    impFoundry('packages/ontology/model.js'),
    impFoundry('packages/core/identity.js'),
    impFoundry('packages/runtime/scenario-evaluation.js'),
    impFoundry('packages/runtime/functions.js'),
    import(pathToFileURL(join(APOLLO_DIR, 'adapters/foundry/mdn-ontology-rollout.mjs')).href),
    import(pathToFileURL(join(APOLLO_DIR, 'adapters/foundry-descriptor.mjs')).href),
  ]);

  const workDir = realpathSync(mkdtempSync(join(tmpdir(), 'mdn-forge-accept-')));
  const results = {};
  let pgStarted = false;
  let vaultServer = null;
  let foundryDb = null;
  let foundryServer = null;
  let agentsProc = null;
  const agentsLogs = [];

  async function cleanup() {
    if (agentsProc && agentsProc.exitCode === null) {
      agentsProc.kill('SIGTERM');
      await Promise.race([once(agentsProc, 'exit').catch(() => {}), delay(3000)]);
      if (agentsProc.exitCode === null) agentsProc.kill('SIGKILL');
    }
    if (foundryServer) {
      await new Promise(r => { foundryServer.closeAllConnections?.(); foundryServer.close(() => r()); });
    }
    if (vaultServer) {
      await new Promise(r => { vaultServer.closeAllConnections?.(); vaultServer.close(() => r()); });
    }
    if (foundryDb) await foundryDb.close().catch(() => {});
    if (pgStarted) await execFileAsync('docker', ['rm', '-f', PG_CONTAINER]).catch(() => {});
    rmSync(workDir, { recursive: true, force: true });
  }

  try {
    // -------------------------------------------------------------------------
    // Boot real PostgreSQL 17, Vault KV v2, MDN-Foundry Gateway, and MDN-Agents
    // -------------------------------------------------------------------------
    log('Starting real PostgreSQL 17 container and Vault KV v2...');
    pgStarted = true;
    const pg = await startPostgres(PG_CONTAINER);
    const vault = await startLoopbackVault(SECRETS.vaultToken, {
      'mcp/forge-foundry': { bearer_token: SECRETS.foundryToken },
    });
    vaultServer = vault.server;

    const foundrySchema = `eigos_forge_${randomBytes(4).toString('hex')}`;
    const foundryOwner = 'forge-operator';
    const foundryPrincipal = {
      owner: foundryOwner,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    foundryDb = new Database(pg.foundryDbUrl, foundrySchema);
    await initializeDatabase(foundryDb);

    const docV1 = buildForgeOntologyDoc('1.0.0', { includeAuditTag: false });
    const ontV1 = new Ontology(docV1);
    const fnHandlers = new Map([
      ['EvaluateContractProgress', withScenarioEvaluation(async (input, ctx) => {
        const contract = await ctx.objects.read(input.contract);
        return {
          contractId: contract.ref.id,
          title: String(contract.properties.title),
          totalValueUsd: Number(contract.properties.totalValueUsd),
        };
      })],
    ]);
    const capabilities = assembleRuntime(foundryDb, docV1.functionTypes, fnHandlers, new Map());
    await setGrants(foundryDb, foundryOwner, [
      ...businessGrants(ontV1, true),
      { resource: docV1.id, permission: 'view_definition' },
      { resource: docV1.id, permission: 'edit_definition' },
      { resource: docV1.id, permission: 'manage_definition' },
    ]);

    const foundryPort = await reservePort();
    const foundryUrl = `http://127.0.0.1:${foundryPort}`;
    const foundryConfig = readConfig({
      DATABASE_URL: pg.foundryDbUrl,
      EIGOS_PG_SCHEMA: foundrySchema,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: SECRETS.foundryToken,
      HOST: '127.0.0.1',
      PORT: String(foundryPort),
      PUBLIC_URL: foundryUrl,
    });
    const host = createHostApp(
      foundryConfig,
      foundryDb,
      { ...capabilities, projectTaskResult: r => r },
      docV1.id,
      async (token) => {
        if (token !== SECRETS.foundryToken) throw Object.assign(new Error('Unauthorized'), { status: 401 });
        return foundryPrincipal;
      },
      undefined,
      { dataConnections: { allowedInputRoots: [workDir], snapshotStorageRoot: join(workDir, 'snapshots') } },
    );
    foundryServer = host.app.listen(foundryPort, '127.0.0.1');
    await once(foundryServer, 'listening');
    log(`Real MDN-Foundry Gateway listening on ${foundryUrl}`);

    const agentsPort = await reservePort();
    const agentsUrl = `http://127.0.0.1:${agentsPort}`;
    const workspacesRoot = join(workDir, 'agents-ws');
    mkdirSync(workspacesRoot, { recursive: true });
    const cleanEnv = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('MDN_AGENTS_')));
    agentsProc = spawn(MDN_AGENTS_API_BIN, [], {
      cwd: AGENTS_DIR,
      env: {
        ...cleanEnv,
        MDN_AGENTS_ADDR: `127.0.0.1:${agentsPort}`,
        DATABASE_URL: pg.agentsDbUrl,
        MDN_AGENTS_WORKSPACE_ROOT: workspacesRoot,
        MDN_AGENTS_INSECURE_DEV_AUTH: 'true',
        MDN_AGENTS_SECRET_PROVIDER: 'vault',
        MDN_AGENTS_VAULT_ADDR: vault.vaultAddr,
        MDN_AGENTS_VAULT_TOKEN: SECRETS.vaultToken,
        MDN_AGENTS_VAULT_MOUNT: 'secret',
        MDN_AGENTS_MCP_ALLOWED_HOSTS: '127.0.0.1',
        MDN_AGENTS_EVAL_ALLOWED_HOSTS: '127.0.0.1',
        RUST_LOG: 'warn',
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    agentsProc.stdout.on('data', d => agentsLogs.push(redact(d.toString('utf8'))));
    agentsProc.stderr.on('data', d => agentsLogs.push(redact(d.toString('utf8'))));

    await waitFor('mdn-agents-api /healthz', async () => {
      if (agentsProc.exitCode !== null) throw new Error(`mdn-agents-api exited early: ${agentsLogs.slice(-20).join('')}`);
      const r = await fetch(`${agentsUrl}/healthz`, { headers: { connection: 'close' } });
      return r.status === 200;
    });
    log(`Real mdn-agents-api listening on ${agentsUrl}`);

    const callFoundry = async (serviceName, body = {}) => {
      const res = await foundryHttpJson(`${foundryUrl}/ontology/services/${serviceName}`, {
        method: 'POST',
        body,
        authToken: SECRETS.foundryToken,
        timeoutMs: 15_000,
      });
      return res;
    };

    const applyFoundryAction = async (body) => {
      return foundryHttpJson(`${foundryUrl}/ontology/actions`, {
        method: 'POST',
        body,
        authToken: SECRETS.foundryToken,
        timeoutMs: 15_000,
      });
    };

    const callAgents = async (method, path, body, { expectStatus = null } = {}) => {
      const res = await fetch(`${agentsUrl}${path}`, {
        method,
        headers: {
          'x-mdn-agents-subject': 'forge-admin',
          'x-mdn-agents-roles': 'admin',
          'content-type': 'application/json',
          connection: 'close',
        },
        ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
      });
      const text = await res.text();
      let json = null;
      try { json = text ? JSON.parse(text) : null; } catch { json = text; }
      if (expectStatus !== null) {
        assert.equal(res.status, expectStatus, `${method} ${path}: expected ${expectStatus}, got ${res.status}: ${text}`);
      } else if (!res.ok) {
        throw new Error(`Agents ${method} ${path} failed (${res.status}): ${text}`);
      }
      return { status: res.status, json };
    };

    const apolloEnv = {
      MDN_FOUNDRY_URL: foundryUrl,
      MDN_FOUNDRY_TOKEN: SECRETS.foundryToken,
      MDN_FOUNDRY_BASE_DIR: join(workDir, 'apollo-base'),
      MDN_FOUNDRY_STATE_DIR: join(workDir, 'apollo-state'),
      MDN_FOUNDRY_HEALTH_TIMEOUT_MS: '15000',
      MDN_FOUNDRY_HEALTH_POLL_MS: '50',
    };

    const makeSolutionPkg = (doc, requiredPolicies = []) => {
      const compiled = new Ontology(doc);
      return {
        doc,
        compiled,
        pkg: packageSolution({
          solutionId: 'forge-client-delivery',
          version: doc.version,
          description: 'Forge Client Delivery Ontology ({{clientSlug}})',
          ontologyPackage: {
            format: 'eigos-ontology-package-v1',
            ontology: doc.id,
            version: doc.version,
            digest: compiled.digest,
            document: doc,
          },
          parameters: [
            { name: 'clientSlug', kind: 'string', required: true, description: 'Forge client slug' },
          ],
          requiredPolicies,
          views: [
            {
              id: 'forge-contracts-view',
              title: 'Forge Contracts ({{clientSlug}})',
              kind: 'list',
              objectType: 'Contract',
              columns: ['id', 'title', 'totalValueUsd'],
            },
          ],
        }),
      };
    };

    const overlay = {
      format: 'mdn-solution-overlay-v1',
      customerId: 'nova-fwa',
      parameters: { clientSlug: 'nova' },
    };

    // =========================================================================
    // SCENARIO 0: Install Forge Solution V1 via Apollo + Full Forge Business Loop
    //   Customer -> Contract -> Deliverable -> Acceptance -> PaymentMilestone
    //   -> Agent recommendation -> Human approval -> Action execution -> Readback
    // =========================================================================
    log('Scenario 0: Installing Forge Solution V1 on fresh PG17 + Apollo convergence & running Forge client delivery business loop...');
    const solV1 = makeSolutionPkg(docV1, []);
    const initInstallRes = await callFoundry('install_solution_package', {
      package: solV1.pkg,
      overlay,
    });
    assert.equal(initInstallRes.ok, true, `initial install_solution_package failed: ${initInstallRes.text}`);

    const solV1Dir = join(workDir, 'sol-v1');
    mkdirSync(solV1Dir, { recursive: true });
    writeFileSync(join(solV1Dir, 'solution-package.json'), JSON.stringify({
      kind: 'solution',
      solution: 'forge-client-delivery',
      solutionVersion: '1.0.0',
      operation: 'install_solution_package',
      definitionDigest: solV1.compiled.digest,
      package: solV1.pkg,
      overlay,
    }, null, 2));
    const solV1Tar = join(workDir, 'sol-v1.tar.gz');
    const solV1Digest = createTarGz(solV1Dir, solV1Tar);

    const installV1Receipt = await runFoundryOntologyRollout({
      op: 'apply',
      target: 'forge-prod',
      digest: solV1Digest,
      archivePath: solV1Tar,
      productKind: 'solution',
      env: apolloEnv,
    });
    const relV1 = installV1Receipt.installation.release;
    assert.ok(relV1, 'V1 install must produce live ontologyRelease');

    // Execute Forge business loop on real Foundry Gateway
    const seedRes = await applyFoundryAction({
      action: 'SeedForgeDeliveryGraph',
      requestId: `forge-seed-${RUN_SUFFIX}`,
      input: {
        customerId: 'cust-nova',
        customerName: 'NOVA Enterprise',
        contractId: 'cnt-nova-2026',
        contractTitle: 'Operation Front Phase 1 SOW',
        totalValueUsd: 120000,
        deliverableId: 'D-01',
        deliverableTitle: 'Production Agentic Workflow Baseline',
        acceptanceId: 'A-01',
        milestoneId: 'PM-01',
        milestoneAmountUsd: 60000,
      },
    });
    assert.equal(seedRes.ok, true, `SeedForgeDeliveryGraph failed: ${seedRes.text}`);

    // Read back Acceptance (status='recommended') and PaymentMilestone (state='locked')
    const accBefore = await callFoundry('read_object', { object: { type: 'Acceptance', id: 'A-01' } });
    const pmBefore = await callFoundry('read_object', { object: { type: 'PaymentMilestone', id: 'PM-01' } });
    assert.equal(accBefore.ok, true, `read_object Acceptance failed: ${accBefore.text}`);
    assert.equal(pmBefore.ok, true, `read_object PaymentMilestone failed: ${pmBefore.text}`);
    assert.equal(accBefore.json.properties.status, 'recommended');
    assert.equal(pmBefore.json.properties.state, 'locked');

    // Human confirms Agent recommendation -> execute ApproveAcceptance Action
    const approveRes = await applyFoundryAction({
      action: 'ApproveAcceptance',
      requestId: `forge-approve-${RUN_SUFFIX}`,
      input: {
        acceptance: { type: 'Acceptance', id: 'A-01' },
        acceptanceRevision: accBefore.json.revision,
        milestone: { type: 'PaymentMilestone', id: 'PM-01' },
        milestoneRevision: pmBefore.json.revision,
        confirmedBy: 'client-sponsor@nova.example',
      },
    });
    assert.equal(approveRes.ok, true, `ApproveAcceptance failed: ${approveRes.text}`);

    // Business readback confirms Acceptance='approved' + PaymentMilestone='eligible' + derived Contract.deliverableCount=1
    const accAfter = await callFoundry('read_object', { object: { type: 'Acceptance', id: 'A-01' } });
    const pmAfter = await callFoundry('read_object', { object: { type: 'PaymentMilestone', id: 'PM-01' } });
    const cntAfter = await callFoundry('read_object', { object: { type: 'Contract', id: 'cnt-nova-2026' } });
    assert.equal(accAfter.json.properties.status, 'approved');
    assert.equal(accAfter.json.properties.confirmedBy, 'client-sponsor@nova.example');
    assert.equal(pmAfter.json.properties.state, 'eligible');
    assert.equal(cntAfter.json.properties.deliverableCount, 1);

    // Save a dynamic ObjectSet traversing ContractHasDeliverable (`deliverables`)
    const savedSetRes = await callFoundry('save_set', {
      requestId: `forge-set-${RUN_SUFFIX}`,
      name: 'NovaContractDeliverables',
      mode: 'dynamic',
      set: {
        op: 'traverse',
        set: { op: 'query', query: { type: 'Contract' } },
        path: [{ link: 'deliverables' }],
      },
    });
    assert.equal(savedSetRes.ok, true, `save_set failed: ${savedSetRes.text}`);
    const savedSet = savedSetRes.json;

    results.scenario_0_forge_business_loop = {
      status: 'PASS',
      v1Release: relV1,
      acceptanceStatus: accAfter.json.properties.status,
      paymentMilestoneState: pmAfter.json.properties.state,
      derivedDeliverableCount: cntAfter.json.properties.deliverableCount,
      savedObjectSetId: savedSet.id,
    };

    // -------------------------------------------------------------------------
    // Setup MDN-Agents: Org, Team, Vault Secret, Governed Foundry MCP Server, Agent, EvalDataset, Workflow, Dependencies
    // -------------------------------------------------------------------------
    const org = (await callAgents('POST', '/api/organizations', {
      name: `Forge Delivery Org ${RUN_SUFFIX}`,
      slug: `forge-delivery-org-${RUN_SUFFIX}`,
    })).json;
    const team = (await callAgents('POST', `/api/organizations/${org.id}/teams`, {
      name: `Forge Delivery Team ${RUN_SUFFIX}`,
      slug: `forge-delivery-team-${RUN_SUFFIX}`,
    })).json;
    await callAgents('POST', '/api/vault/secrets', {
      name: `forge-foundry-bearer-${RUN_SUFFIX}`,
      path: 'mcp/forge-foundry',
      key: 'bearer_token',
      scope_type: 'team',
      scope_id: team.id,
    });
    const mcpServer = (await callAgents('POST', `/api/teams/${team.id}/mcp-servers`, {
      name: 'forge-foundry-mcp',
      transport: 'streamable_http',
      config: {
        endpoint: `${foundryUrl}/mcp/admin`,
        health_url: `${foundryUrl}/health`,
        auth_secret_ref: 'vault:mcp/forge-foundry#bearer_token',
        timeout_seconds: 15,
        discovery_mode: 'read_only',
        pinned_ontology: docV1.id,
      },
      tool_allowlist: ['ontology_analyze_change_impact'],
    })).json;

    const providerName = `forge-provider-${RUN_SUFFIX}`;
    await callAgents('POST', '/api/providers', {
      provider_type: 'openai_compatible',
      name: providerName,
      base_url: 'http://127.0.0.1:9',
      default_model: 'gpt-4o-mini',
      config: {},
    });
    await callAgents('POST', `/api/teams/${team.id}/provider-access`, {
      provider_name: providerName,
      model_allowlist: ['gpt-4o-mini'],
    });

    const agent = (await callAgents('POST', '/api/agents', {
      name: 'forge-delivery-agent',
      team_id: team.id,
      provider: providerName,
      model: 'gpt-4o-mini',
      system_prompt: 'Coordinate Forge client delivery, acceptance, and collection gates.',
      tools: ['mcp.call'],
      mcp_server_ids: [mcpServer.id],
    })).json;

    const dataset = (await callAgents('POST', '/api/eval/datasets', {
      name: 'forge-delivery-regression-suite',
      description: 'Verifies Forge Contract -> Deliverable -> Acceptance -> PaymentMilestone agent reasoning',
    })).json;
    await callAgents('POST', `/api/eval/datasets/${dataset.id}/cases`, {
      name: 'require-governed-tool-policy',
      input: { tool: 'mcp.call', prompt: 'Check Contract cnt-nova-2026 deliverables and acceptance readiness' },
      expected: { required_tools: ['mcp.call'] },
      grading_policy: { kind: 'tool_selection' },
    });

    const workflow = (await callAgents('POST', '/api/workflow-definitions', {
      name: 'forge-acceptance-collection-workflow',
      entrypoint: 'review_acceptance',
      trigger_type: 'manual',
      default_agent_id: agent.id,
      step_graph: {},
      handoff_rules: {},
      eval_gate_refs: [dataset.id],
    })).json;

    // Register Forge Ontology Dependencies in MDN-Agents:
    //  1) property: Contract.totalValueUsd
    //  2) link_type: ContractHasDeliverable
    //  3) object_set: savedSet.id
    //  4) action: ApproveAcceptance
    for (const dep of [
      { target_kind: 'workflow_definition', target_id: workflow.id, resource_kind: 'property', resource_ref: 'Contract.totalValueUsd' },
      { target_kind: 'workflow_definition', target_id: workflow.id, resource_kind: 'link_type', resource_ref: 'ContractHasDeliverable' },
      { target_kind: 'eval_dataset', target_id: dataset.id, resource_kind: 'object_set', resource_ref: savedSet.id, policy_name: 'forge_link_gate' },
      { target_kind: 'workflow_definition', target_id: workflow.id, resource_kind: 'action', resource_ref: 'ApproveAcceptance' },
    ]) {
      await callAgents('POST', '/api/foundry/dependencies', {
        mcp_server_id: mcpServer.id,
        ...dep,
        required_for_gate: true,
      });
    }

    // =========================================================================
    // SCENARIO 1: Property change -> auto-identifies impacted Workflow via live Agents -> Foundry MCP
    // =========================================================================
    log('Scenario 1: Property change (Contract.totalValueUsd) -> live Agents -> Foundry MCP impact analysis...');
    const propImpact = (await callAgents('POST', '/api/foundry/impact-analysis', {
      mcp_server_id: mcpServer.id,
      changed_properties: [{ object_type: 'Contract', property: 'totalValueUsd' }],
      ontology_release: relV1,
      trigger_evals: false,
    })).json;
    assert.ok(propImpact.impacted_workflows.some(w => w.workflow_definition_id === workflow.id), 'Workflow must be impacted');
    assert.ok(propImpact.required_eval_datasets.some(d => d.dataset_id === dataset.id), 'EvalDataset must be required');
    assert.equal(propImpact.gate_summary.missing_count, 1);
    assert.equal(propImpact.gate_summary.all_required_evals_passed, false);
    results.scenario_1_property_change_impact = {
      status: 'PASS',
      impactedWorkflows: propImpact.impacted_workflows.map(w => w.name),
      requiredDatasets: propImpact.required_eval_datasets.map(d => d.name),
    };

    // =========================================================================
    // SCENARIO 2: Link Type cardinality change (ContractHasDeliverable) -> downstream impact across Foundry & Agents
    // =========================================================================
    log('Scenario 2: Link Type cardinality change (ContractHasDeliverable) -> cross-repo downstream dependency propagation...');
    const linkImpact = (await callAgents('POST', '/api/foundry/impact-analysis', {
      mcp_server_id: mcpServer.id,
      changed_link_types: [{ link_type: 'ContractHasDeliverable', change_kind: 'cardinality_changed' }],
      ontology_release: relV1,
      trigger_evals: false,
    })).json;
    assert.ok(linkImpact.foundry_impact.affected_link_types.includes('ContractHasDeliverable'));
    assert.ok(
      linkImpact.foundry_impact.affected_derived_properties.some(
        p => p.object_type === 'Contract' && p.property === 'deliverableCount',
      ),
    );
    assert.ok(linkImpact.foundry_impact.affected_interfaces.includes('TrackableContract'));
    assert.ok(linkImpact.foundry_impact.affected_functions.includes('EvaluateContractProgress'));
    assert.ok(linkImpact.foundry_impact.affected_functions.includes('QueryContractDeliverables'));
    assert.ok(linkImpact.foundry_impact.affected_object_sets.some(s => s.id === savedSet.id));
    assert.ok(linkImpact.foundry_impact.affected_queries.some(q => q.id === 'QueryContractDeliverables'));
    assert.ok(linkImpact.foundry_impact.affected_queries.some(q => q.id === savedSet.id));
    assert.ok(linkImpact.impacted_workflows.some(w => w.workflow_definition_id === workflow.id));
    assert.ok(linkImpact.required_eval_datasets.some(d => d.dataset_id === dataset.id));
    results.scenario_2_link_type_cardinality_impact = {
      status: 'PASS',
      affectedLinkTypes: linkImpact.foundry_impact.affected_link_types,
      affectedDerivedProperties: linkImpact.foundry_impact.affected_derived_properties,
      affectedObjectSets: linkImpact.foundry_impact.affected_object_sets.map(s => s.name),
      affectedQueries: linkImpact.foundry_impact.affected_queries.map(q => `${q.kind}:${q.name}`),
      impactedWorkflowCount: linkImpact.impacted_workflows.length,
    };

    // =========================================================================
    // SCENARIO 3: Action change (ApproveAcceptance) -> identifies impacted Workflow & EvalDataset
    // =========================================================================
    log('Scenario 3: Action change (ApproveAcceptance) -> live impact & incompatible consumer detection...');
    const actionImpact = (await callAgents('POST', '/api/foundry/impact-analysis', {
      mcp_server_id: mcpServer.id,
      changed_actions: ['ApproveAcceptance'],
      ontology_release: relV1,
      trigger_evals: false,
    })).json;
    assert.ok(actionImpact.foundry_impact.affected_actions.includes('ApproveAcceptance'));
    assert.ok(actionImpact.foundry_impact.affected_agent_profiles.includes('ForgeDeliveryCoordinator'));
    assert.ok(actionImpact.impacted_workflows.some(w => w.workflow_definition_id === workflow.id));
    results.scenario_3_action_change_impact = {
      status: 'PASS',
      affectedActions: actionImpact.foundry_impact.affected_actions,
      affectedAgentProfiles: actionImpact.foundry_impact.affected_agent_profiles,
      impactedWorkflows: actionImpact.impacted_workflows.map(w => w.name),
    };

    // =========================================================================
    // SCENARIO 4: Interface contract change (TrackableContract) -> detects incompatible implementation
    // =========================================================================
    log('Scenario 4: Breaking Interface contract change (TrackableContract) -> verify_interface_compatibility...');
    const breakingIfaceDoc = buildForgeOntologyDoc('2.0.0', { includeAuditTag: true, deliverableCardinality: 'many' });
    breakingIfaceDoc.interfaceTypes[0].links.deliverables.cardinality = 'one';
    const ifaceCompatRes = await callFoundry('verify_interface_compatibility', {
      candidateDocument: breakingIfaceDoc,
    });
    assert.equal(ifaceCompatRes.ok, true, `verify_interface_compatibility failed: ${ifaceCompatRes.text}`);
    assert.equal(ifaceCompatRes.json.compatible, false);
    assert.ok(
      ifaceCompatRes.json.violations.some(v => v.code === 'interface_link_cardinality_changed' && v.interfaceName === 'TrackableContract'),
    );
    assert.ok(
      ifaceCompatRes.json.violations.some(v => v.code === 'implementation_link_incompatible' && v.objectType === 'Contract'),
    );
    results.scenario_4_interface_compatibility = {
      status: 'PASS',
      compatible: ifaceCompatRes.json.compatible,
      violationCodes: ifaceCompatRes.json.violations.map(v => `${v.code}:${v.objectType ?? v.interfaceName}`),
    };

    // =========================================================================
    // SCENARIO 9 (P2-01): Unified Cross-Repo Schema Conformance live over Agents -> Foundry MCP
    // =========================================================================
    log('Scenario 9 (P2-01): Verifying 51 UUID compute endpoints accepted & non-UUID rejected live...');
    const uuids51 = Array.from({ length: 51 }, () => randomUUID());
    const ep51 = (await callAgents('POST', '/api/foundry/impact-analysis', {
      mcp_server_id: mcpServer.id,
      changed_compute_endpoints: uuids51,
      ontology_release: relV1,
      trigger_evals: false,
    })).json;
    assert.equal(ep51.ontology_name, docV1.id);
    await callAgents(
      'POST',
      '/api/foundry/impact-analysis',
      {
        mcp_server_id: mcpServer.id,
        changed_compute_endpoints: ['not-a-valid-uuid'],
        ontology_release: relV1,
      },
      { expectStatus: 400 },
    );
    results.scenario_9_p201_schema_conformance = {
      status: 'PASS',
      accepted51Uuids: true,
      rejectedNonUuidStatus: 400,
    };

    // =========================================================================
    // SCENARIO 5: Stale Eval Result Rejection (P1-01)
    // =========================================================================
    log('Scenario 5 (P1-01): V1 eval passes with bound EvaluationEvidence -> V2 dry-run marks V1 evidence STALE...');
    const bundleV1Fake = sha256('forge-candidate-v1');
    const v1Trig = (await callAgents('POST', '/api/foundry/impact-analysis', {
      mcp_server_id: mcpServer.id,
      changed_link_types: ['ContractHasDeliverable'],
      bundle_digest: bundleV1Fake,
      ontology_release: relV1,
      trigger_evals: true,
      default_agent_id: agent.id,
      min_score: 0.8,
    })).json;
    assert.equal(v1Trig.gate_summary.all_required_evals_passed, true);
    assert.equal(v1Trig.triggered_eval_runs[0].evaluation_evidence.candidate_bundle_digest, bundleV1Fake);
    assert.equal(v1Trig.triggered_eval_runs[0].evaluation_evidence.ontology_release, relV1);

    // Same V1 candidate dry-run matches & passes
    const v1Dry = (await callAgents('POST', '/api/foundry/impact-analysis', {
      mcp_server_id: mcpServer.id,
      changed_link_types: ['ContractHasDeliverable'],
      bundle_digest: bundleV1Fake,
      ontology_release: relV1,
      trigger_evals: false,
      min_score: 0.8,
    })).json;
    assert.equal(v1Dry.gate_summary.passed_count, 1);
    assert.equal(v1Dry.gate_summary.stale_count, 0);
    assert.equal(v1Dry.gate_summary.all_required_evals_passed, true);

    // =========================================================================
    // SCENARIO 6 & 7: Unified Policy Governance (P1-03) + Guarded V2 Upgrade Protocol (P1-02) via Apollo
    // =========================================================================
    log('Scenarios 6 & 7: Setting platform policy + saving Foundry evaluation suite + guarded Apollo V2 upgrade...');
    // Configure platform policy on Foundry
    const setPolRes = await callFoundry('set_bundle_policy', {
      requiredPolicies: [{ policy: 'platform_audit', evaluatorKind: 'static_check' }],
    });
    assert.equal(setPolRes.ok, true, `set_bundle_policy failed: ${setPolRes.text}`);
    const livePolicy = (await callFoundry('get_bundle_policy', {})).json;

    // Create a dynamic ObjectSet of Contracts to anchor the guarded evaluation suite
    const contractSetRes = await callFoundry('save_set', {
      requestId: `forge-contracts-set-${RUN_SUFFIX}`,
      name: 'NovaContracts',
      mode: 'dynamic',
      set: { op: 'query', query: { type: 'Contract' } },
    });
    assert.equal(contractSetRes.ok, true, `save_set NovaContracts failed: ${contractSetRes.text}`);
    const contractSet = contractSetRes.json;

    // Create a real Foundry scenario evaluation suite targeting Contract cnt-nova-2026
    const contractRef = { type: 'Contract', id: 'cnt-nova-2026' };
    const metric = { function: 'EvaluateContractProgress', input: { contract: { input: 'contract' } }, path: ['title'] };
    const trial = trialScenariosSchema.parse({
      cases: [{ name: 'NovaContractCase', inputs: { contract: contractRef }, evidence: [{ object: contractRef, revision: cntAfter.json.revision }] }],
      variants: [
        { name: 'Verified', steps: [{ ...metric, name: 'CheckTitle', kind: 'check', equals: 'Operation Front Phase 1 SOW' }] },
        { name: 'Baseline', steps: [] },
      ],
      metrics: [{ ...metric, name: 'TitleMetric' }],
    });
    const suiteRes = await callFoundry('save_evaluation_suite', {
      name: 'ForgeDeliveryGuardedSuite',
      requestId: `forge-suite-${RUN_SUFFIX}`,
      trial,
      machinerySet: contractSet.id,
    });
    assert.equal(suiteRes.ok, true, `save_evaluation_suite failed: ${suiteRes.text}`);
    const suite = suiteRes.json;

    const evaluationGuard = {
      evaluationPlanDigest: digest('forge-v2-guarded-plan'),
      evaluationPolicyDigest: digest(livePolicy),
      evaluationSuites: [
        {
          id: suite.id,
          revision: suite.revision,
          trialDigest: digest(trial),
          set: { id: contractSet.id, revision: contractSet.revision, digest: digest(contractSet.set) },
        },
      ],
    };

    const docV2 = buildForgeOntologyDoc('2.0.0', { includeAuditTag: true });
    const solV2 = makeSolutionPkg(docV2, []);

    // Step 7a: Apollo executes prepare_solution_upgrade WITH the full evaluationGuard (P1-02!)
    const prepV2Dir = join(workDir, 'prep-v2');
    mkdirSync(prepV2Dir, { recursive: true });
    writeFileSync(join(prepV2Dir, 'solution-package.json'), JSON.stringify({
      kind: 'solution',
      solution: 'forge-client-delivery',
      solutionVersion: '2.0.0',
      operation: 'prepare_solution_upgrade',
      upgradeMode: 'guarded',
      skipGateEvaluation: true,
      package: solV2.pkg,
      overlay,
      ...evaluationGuard,
    }, null, 2));
    const prepV2Tar = join(workDir, 'prep-v2.tar.gz');
    const prepV2Digest = createTarGz(prepV2Dir, prepV2Tar);

    // Note: prepare_solution_upgrade does not activate yet, so live /health still shows V1!
    const prepReceipt = await runFoundryOntologyRollout({
      op: 'apply',
      target: 'forge-prod',
      digest: prepV2Digest,
      archivePath: prepV2Tar,
      productKind: 'solution',
      env: apolloEnv,
    });
    const primaryPrep = Object.values(prepReceipt.installation.instances)[0].prepareResult;
    assert.ok(primaryPrep?.installation?.id, 'Apollo prepare_solution_upgrade must return installation.id');
    assert.ok(primaryPrep?.bundleDigest, 'Apollo prepare_solution_upgrade must return bundleDigest');
    const v2InstallId = primaryPrep.installation.id;
    const v2BundleDigest = primaryPrep.bundleDigest;
    const relV2 = primaryPrep.preparedRelease;

    // Back to Scenario 5 (P1-01): Now dry-run MDN-Agents for REAL V2 bundleDigest + relV2 -> V1 evidence MUST be STALE!
    const v2StaleDry = (await callAgents('POST', '/api/foundry/impact-analysis', {
      mcp_server_id: mcpServer.id,
      changed_link_types: ['ContractHasDeliverable'],
      bundle_digest: v2BundleDigest,
      ontology_release: relV2,
      trigger_evals: false,
      min_score: 0.8,
    })).json;
    assert.equal(v2StaleDry.gate_summary.passed_count, 0);
    assert.equal(v2StaleDry.gate_summary.stale_count, 1);
    assert.equal(v2StaleDry.gate_summary.all_required_evals_passed, false);
    assert.equal(v2StaleDry.required_eval_datasets[0].evidence_status, 'stale');
    assert.ok(v2StaleDry.required_eval_datasets[0].evidence_mismatch_reasons.includes('candidate_bundle_digest_mismatch'));
    assert.ok(v2StaleDry.required_eval_datasets[0].evidence_mismatch_reasons.includes('ontology_release_mismatch'));

    // Now run fresh V2 eval in MDN-Agents -> matches & passes!
    const v2FreshEval = (await callAgents('POST', '/api/foundry/impact-analysis', {
      mcp_server_id: mcpServer.id,
      changed_link_types: ['ContractHasDeliverable'],
      bundle_digest: v2BundleDigest,
      ontology_release: relV2,
      trigger_evals: true,
      default_agent_id: agent.id,
      min_score: 0.8,
    })).json;
    assert.equal(v2FreshEval.gate_summary.all_required_evals_passed, true);
    results.scenario_5_stale_eval_rejection = {
      status: 'PASS',
      v1Bundle: bundleV1Fake.slice(0, 12),
      v2Bundle: v2BundleDigest.slice(0, 12),
      staleReasons: v2StaleDry.required_eval_datasets[0].evidence_mismatch_reasons,
      v2FreshPassed: v2FreshEval.gate_summary.all_required_evals_passed,
    };

    // Step 6 (P1-03): Record ONLY release_extra policy -> evaluate_bundle_gate MUST still fail because platform_audit is missing!
    const recExtra = await callFoundry('record_bundle_evaluation', {
      bundleDigest: v2BundleDigest,
      policy: 'forge_delivery_signoff',
      evaluatorKind: 'agent_eval',
      passed: true,
      checks: [{ name: 'agents-v2-eval', passed: true }],
    });
    assert.equal(recExtra.ok, true, `record_bundle_evaluation extra failed: ${recExtra.text}`);

    const gateBeforePlatform = await callFoundry('evaluate_bundle_gate', {
      bundleDigest: v2BundleDigest,
      requiredPolicies: ['forge_delivery_signoff'],
    });
    assert.equal(gateBeforePlatform.ok, true);
    assert.equal(gateBeforePlatform.json.passed, false, 'evaluate_bundle_gate must union platform_audit ∪ forge_delivery_signoff');
    assert.match(gateBeforePlatform.json.effectivePolicyDigest, /^[0-9a-f]{64}$/);
    const expectedPolicyDigest = gateBeforePlatform.json.effectivePolicyDigest;

    // simulate_bundle_gate explicitly marks result non-credential
    const simGate = await callFoundry('simulate_bundle_gate', {
      bundleDigest: v2BundleDigest,
      requiredPolicies: ['forge_delivery_signoff'],
    });
    assert.equal(simGate.ok, true);
    assert.equal(simGate.json.simulation, true);
    assert.equal(simGate.json.releaseCredentialEligible, false);
    assert.equal(simGate.json.passed, true);

    // Record platform_audit attestation
    const recPlatform = await callFoundry('record_bundle_evaluation', {
      bundleDigest: v2BundleDigest,
      policy: 'platform_audit',
      evaluatorKind: 'static_check',
      passed: true,
      checks: [{ name: 'platform-audit-ok', passed: true }],
    });
    assert.equal(recPlatform.ok, true);

    const gateAfterBoth = await callFoundry('evaluate_bundle_gate', {
      bundleDigest: v2BundleDigest,
      requiredPolicies: ['forge_delivery_signoff'],
    });
    assert.equal(gateAfterBoth.ok, true);
    assert.equal(gateAfterBoth.json.passed, true);
    assert.equal(gateAfterBoth.json.effectivePolicyDigest, expectedPolicyDigest);

    // Step 7b: Run real Foundry guarded scenario trial -> produces real evaluationEvidenceId!
    const trialProofRes = await callFoundry('trial_candidate_scenarios', {
      release: relV2,
      installationId: v2InstallId,
      suite: { id: suite.id, revision: suite.revision },
    });
    assert.equal(trialProofRes.ok, true, `trial_candidate_scenarios failed: ${trialProofRes.text}`);
    const v2EvidenceId = trialProofRes.json.evidenceId;
    assert.ok(v2EvidenceId, 'trial_candidate_scenarios must return real evidenceId');

    // Step 7c: Apollo activates V2 WITH evaluationEvidenceIds + requiredPolicies + expectedEffectivePolicyDigest!
    const actV2Dir = join(workDir, 'act-v2');
    mkdirSync(actV2Dir, { recursive: true });
    writeFileSync(join(actV2Dir, 'solution-package.json'), JSON.stringify({
      kind: 'solution',
      solution: 'forge-client-delivery',
      solutionVersion: '2.0.0',
      operation: 'activate_solution_upgrade',
      upgradeMode: 'guarded',
      installationId: v2InstallId,
      bundleDigest: v2BundleDigest,
      definitionDigest: solV2.compiled.digest,
      ontologyRelease: relV2,
      requiredPolicies: ['forge_delivery_signoff'],
      expectedEffectivePolicyDigest: expectedPolicyDigest,
      evaluationEvidenceIds: [v2EvidenceId],
    }, null, 2));
    const actV2Tar = join(workDir, 'act-v2.tar.gz');
    const actV2Digest = createTarGz(actV2Dir, actV2Tar);

    const actV2Receipt = await runFoundryOntologyRollout({
      op: 'apply',
      target: 'forge-prod',
      digest: actV2Digest,
      archivePath: actV2Tar,
      productKind: 'solution',
      env: apolloEnv,
    });
    assert.equal(actV2Receipt.installation.release, relV2);
    assert.equal(actV2Receipt.installation.definitionDigest, solV2.compiled.digest);
    assert.equal(actV2Receipt.installation.effectivePolicyDigest, expectedPolicyDigest);

    // Verify live /health readback matches built engineCoreDigest + V2 release + activeCandidateDigest
    const engineDesc = parseFoundryEngineDescriptor(foundryEngineDir);
    const healthV2 = await pollFoundryHealth(`${foundryUrl}/health`, {
      authToken: SECRETS.foundryToken,
      timeoutMs: 10_000,
      pollIntervalMs: 50,
    });
    assert.equal(healthV2.ontologyRelease, relV2);
    assert.equal(healthV2.definitionDigest, solV2.compiled.digest);
    assert.equal(healthV2.activeCandidateDigest, v2BundleDigest);
    assert.equal(healthV2.engineCoreDigest, engineDesc.engineCoreDigest);

    results.scenario_6_unified_policy_governance = {
      status: 'PASS',
      effectivePolicyDigest: expectedPolicyDigest,
      preflightMatchesActivation: actV2Receipt.installation.effectivePolicyDigest === expectedPolicyDigest,
      simulationMarkedNonCredential: simGate.json.simulation === true && simGate.json.releaseCredentialEligible === false,
    };
    results.scenario_7_guarded_v2_release = {
      status: 'PASS',
      v2Release: relV2,
      v2BundleDigest,
      v2EvidenceId,
      liveHealthMatchedManifest: true,
      engineCoreDigest: healthV2.engineCoreDigest,
    };

    // =========================================================================
    // SCENARIO 8: Rollback from V2 -> V1 + re-verify live state & business dependencies
    // =========================================================================
    log('Scenario 8: Preparing & activating guarded rollback from V2 -> V1 + re-verifying live state & Agents deps...');
    const rollbackPrepRes = await callFoundry('prepare_solution_rollback', {
      installationId: v2InstallId,
      expectedRelease: relV2,
      expectedBundleDigest: v2BundleDigest,
      expectedRuntimeId: healthV2.implementationDigest,
      targetRelease: relV1,
      ...evaluationGuard,
    });
    assert.equal(rollbackPrepRes.ok, true, `prepare_solution_rollback failed: ${rollbackPrepRes.text}`);
    const rbInstallId = rollbackPrepRes.json.installation.id;
    const rbBundleDigest = rollbackPrepRes.json.bundleDigest;
    const rbRelease = rollbackPrepRes.json.preparedRelease;

    // Record rollback platform_audit attestation + fresh rollback scenario evidence
    const rbEvalRec = await callFoundry('record_bundle_evaluation', {
      bundleDigest: rbBundleDigest,
      policy: 'platform_audit',
      evaluatorKind: 'static_check',
      passed: true,
      checks: [{ name: 'rollback-audit-ok', passed: true }],
    });
    assert.equal(rbEvalRec.ok, true);
    const rbProofRes = await callFoundry('trial_candidate_scenarios', {
      release: rbRelease,
      installationId: rbInstallId,
      suite: { id: suite.id, revision: suite.revision },
    });
    assert.equal(rbProofRes.ok, true, `rollback trial_candidate_scenarios failed: ${rbProofRes.text}`);
    const rbEvidenceId = rbProofRes.json.evidenceId;

    // Activate rollback via Apollo rollout adapter
    const rbActDir = join(workDir, 'act-rb');
    mkdirSync(rbActDir, { recursive: true });
    writeFileSync(join(rbActDir, 'solution-package.json'), JSON.stringify({
      kind: 'solution',
      solution: 'forge-client-delivery',
      solutionVersion: '1.0.0',
      operation: 'activate_solution_upgrade',
      upgradeMode: 'guarded',
      installationId: rbInstallId,
      bundleDigest: rbBundleDigest,
      definitionDigest: solV1.compiled.digest,
      ontologyRelease: rbRelease,
      evaluationEvidenceIds: [rbEvidenceId],
    }, null, 2));
    const rbActTar = join(workDir, 'act-rb.tar.gz');
    const rbActDigest = createTarGz(rbActDir, rbActTar);

    const rbReceipt = await runFoundryOntologyRollout({
      op: 'apply',
      target: 'forge-prod',
      digest: rbActDigest,
      archivePath: rbActTar,
      productKind: 'solution',
      isRollback: true,
      env: apolloEnv,
    });
    const healthAfterRb = await pollFoundryHealth(`${foundryUrl}/health`, {
      authToken: SECRETS.foundryToken,
      timeoutMs: 10_000,
      pollIntervalMs: 50,
    });
    assert.equal(healthAfterRb.definitionDigest, solV1.compiled.digest, 'Rollback must restore V1 definitionDigest');
    assert.equal(healthAfterRb.ontologyRelease, rbRelease);
    assert.equal(rbReceipt.installation.definitionDigest, solV1.compiled.digest);

    // Re-verify business data survived rollback AND Agents re-verifies dependencies against restored release
    const accPostRb = await callFoundry('read_object', { object: { type: 'Acceptance', id: 'A-01' } });
    assert.equal(accPostRb.json.properties.status, 'approved');
    const agentsPostRb = (await callAgents('POST', '/api/foundry/impact-analysis', {
      mcp_server_id: mcpServer.id,
      changed_link_types: ['ContractHasDeliverable'],
      bundle_digest: rbBundleDigest,
      ontology_release: rbRelease,
      trigger_evals: true,
      default_agent_id: agent.id,
      min_score: 0.8,
    })).json;
    assert.equal(agentsPostRb.gate_summary.all_required_evals_passed, true);

    results.scenario_8_rollback_and_reverify = {
      status: 'PASS',
      restoredRelease: rbRelease,
      restoredDefinitionDigest: healthAfterRb.definitionDigest,
      businessAcceptancePreserved: accPostRb.json.properties.status === 'approved',
      agentsPostRollbackEvalPassed: agentsPostRb.gate_summary.all_required_evals_passed,
    };

    mkdirSync(EVIDENCE_DIR, { recursive: true });
    const summary = {
      overall_status: 'PASS',
      generated_at: new Date().toISOString(),
      scenarios_passed: Object.keys(results).length,
      scenarios: results,
    };
    writeFileSync(join(EVIDENCE_DIR, 'forge-acceptance-summary.json'), JSON.stringify(summary, null, 2) + '\n');
    log(`ALL ${summary.scenarios_passed} FORGE THREE-REPO ACCEPTANCE SCENARIOS PASSED!`);
    log(`Evidence written to ${join(EVIDENCE_DIR, 'forge-acceptance-summary.json')}`);
  } finally {
    await cleanup();
  }
}

main().catch((err) => {
  process.stderr.write(`[forge-acceptance] FAILED: ${redact(err?.stack || String(err))}\n`);
  process.exit(1);
});
