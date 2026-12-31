import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { digest } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import {
  SolutionInstaller,
  listSolutionInstallJobs,
  loadCustomerSolution,
  packageSolution,
  resolveSolutionForCustomer,
} from '../packages/runtime/solution-packages.js';

async function drainIndexing(indexing: Indexing) {
  let processed = 0;
  while (await indexing.runOne()) processed += 1;
  return processed;
}

function crmOntologyDoc(version: string, withHealthScore = false): OntologyDocument {
  const props: OntologyDocument['objectTypes'][number]['properties'] = {
    id: { description: 'Account ID', schema: { type: 'string' }, required: true },
    name: { description: 'Company name', schema: { type: 'string' }, required: true },
    arrUsd: { description: 'Annual recurring revenue (USD)', schema: { type: 'number' }, required: true },
    tier: { description: 'Customer tier', schema: { type: 'string' }, required: false },
  };
  const dsProps: Record<string, string> = {
    id: 'id',
    name: 'name',
    arrUsd: 'arrUsd',
    tier: 'tier',
  };
  if (withHealthScore) {
    props.healthScore = { description: 'Account health score (0-100)', schema: { type: 'number' }, required: false };
    dsProps.healthScore = 'healthScore';
  }
  return {
    id: 'CrmRevenue',
    version,
    objectTypes: [
      {
        apiName: 'CustomerAccount',
        displayName: 'Customer Account',
        description: 'B2B CRM customer account',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: props,
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [
      {
        apiName: 'ReadCrmFeed',
        description: 'Synthetic CRM feed source',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'CrmSource',
      },
    ],
    dataSources: [
      {
        apiName: 'CrmFeed',
        objectType: 'CustomerAccount',
        function: 'ReadCrmFeed',
        properties: dsProps,
      },
    ],
  };
}

function buildCrmSolutionPackage(version: string, withHealthScore = false) {
  const doc = crmOntologyDoc(version, withHealthScore);
  const compiled = new Ontology(doc);
  return packageSolution({
    solutionId: 'b2b-crm-revenue',
    version,
    description: 'Reusable B2B CRM Revenue solution package',
    ontologyPackage: {
      format: 'eigos-ontology-package-v1',
      ontology: doc.id,
      version: doc.version,
      digest: compiled.digest,
      document: doc,
    },
    parameters: [
      { name: 'currency', kind: 'string', required: true, description: 'Reporting currency code' },
      { name: 'minArrAlert', kind: 'number', required: false, default: 10000, description: 'Alert threshold' },
      { name: 'crmConnectionRef', kind: 'connection_ref', required: true, description: 'Customer CRM connection name' },
    ],
    pipelineTemplates: [
      {
        alias: 'accounts',
        name: 'crm-accounts-ingest',
        version,
        targetDatasource: 'CrmFeed',
        definition: {
          primaryInput: 'raw',
          inputs: [{ alias: 'raw', connectionName: 'crm-default' }],
          steps: [
            {
              id: 'parse-nums',
              kind: 'normalize',
              rules: [
                { field: 'id', trim: true },
                { field: 'name', trim: true },
                { field: 'arrUsd', parseNumber: true },
                ...(withHealthScore ? [{ field: 'healthScore', parseNumber: true }] : []),
              ],
            },
          ],
          expectations: [
            { name: 'pk-present', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' },
            { name: 'name-required', kind: 'not_null', field: 'name', onFailure: 'quarantine_row' },
          ],
        },
      },
    ],
    requiredPolicies: [
      { policy: 'pipeline_sample_diff', evaluatorKind: 'pipeline_diff' },
      { policy: 'semantic_signoff', evaluatorKind: 'human_signoff' },
    ],
    views: [
      {
        id: 'accounts-list',
        title: 'Customer Accounts',
        kind: 'list',
        objectType: 'CustomerAccount',
        columns: ['id', 'name', 'arrUsd', 'tier'],
      },
    ],
  });
}

test('action forms require a bound Action at packaging and when importing a previously sealed package', () => {
  const { ontologyPackage } = buildCrmSolutionPackage('1.0.0');
  const input = { solutionId: 'crm', version: '1.0.0', description: 'CRM views', ontologyPackage };
  const form = { id: 'follow-up', title: 'Follow up', kind: 'action_form', objectType: 'CustomerAccount' };
  const missingAction = { message: 'Action form "follow-up" requires an Action' };
  assert.throws(() => packageSolution({ ...input, views: [form] }), missingAction);
  assert.throws(() => packageSolution({ ...input, views: [{ ...form, action: 'Unknown' }] }),
    /View "follow-up" references unknown Action "Unknown"/);

  const list = { ...form, kind: 'list' };
  const valid = packageSolution({ ...input, views: [list] });
  const overlay = { format: 'mdn-solution-overlay-v1', customerId: 'acme' };
  assert.deepEqual(resolveSolutionForCustomer(valid, overlay).views, [list]);

  // v0.16 could seal actionless forms. Supply a matching digest to exercise import-time validation.
  const { packageDigest, ...unsigned } = valid;
  const { document, ...identity } = ontologyPackage;
  const oldPackage = { ...unsigned, views: [form] };
  const oldDigest = digest({ ...oldPackage, ontologyPackage: identity });
  assert.throws(() => resolveSolutionForCustomer({ ...oldPackage, packageDigest: oldDigest }, overlay), missingAction);
});

async function createIsolatedCustomerEnv(tag: string) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = `eigos_d4a_${tag}_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const db = new Database(url, schema);
  await initializeDatabase(db);
  const metadata = new Metadata(db, 'CrmRevenue');
  const doc = crmOntologyDoc('1.0.0');
  const capabilities = assembleRuntime(
    db,
    doc.functionTypes,
    new Map([['ReadCrmFeed', async () => ({})]]),
    new Map([['CrmFeed', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }]]),
  );
  await setGrants(db, 'publisher', [
    { resource: 'CrmRevenue', permission: 'view_definition' },
    { resource: 'CrmRevenue', permission: 'edit_definition' },
    { resource: 'CrmRevenue', permission: 'manage_definition' },
  ]);
  const publisher = await Access.load(db, {
    owner: 'publisher',
    scopes: ['ontology:read', 'ontology:write'],
  });
  const close = async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); }
    finally { await db.close(); }
  };
  return { db, schema, metadata, capabilities, publisher, close };
}

test('D4a Two-Customer CRM Acceptance: same immutable SolutionPackage installed into isolated Customer A & B with different schemas, independent D2-gated upgrade of Customer B only', async t => {
  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d4a-twocust-'));
  const dirA = join(workDir, 'cust-a');
  const snapA = join(workDir, 'snap-a');
  const dirB = join(workDir, 'cust-b');
  const snapB = join(workDir, 'snap-b');
  for (const d of [dirA, snapA, dirB, snapB]) mkdirSync(d, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  // Customer A has schema: acct_code,company_name,annual_usd,tier
  writeFileSync(
    join(dirA, 'a_crm.csv'),
    [
      'acct_code,company_name,annual_usd,tier',
      'A-100,Acme Alpha,120000,enterprise',
      'A-200,Apollo Labs,45000,growth',
    ].join('\n') + '\n',
  );

  // Customer B has completely unfamiliar schema: crm_uid,org_title,arr_usd,segment,score_raw
  writeFileSync(
    join(dirB, 'b_crm.csv'),
    [
      'crm_uid,org_title,arr_usd,segment,score_raw',
      'B-900,Boreal Systems,250000,strategic,92',
      'B-901,Beacon Cloud,60000,midmarket,78',
    ].join('\n') + '\n',
  );

  const pkgV1 = buildCrmSolutionPackage('1.0.0', false);
  const pkgV2 = buildCrmSolutionPackage('1.1.0', true);

  // Security & validation checks on package & overlay resolver
  assert.throws(
    () => resolveSolutionForCustomer({ ...pkgV1, description: 'tampered' }, { format: 'mdn-solution-overlay-v1', customerId: 'x' }),
    /digest integrity mismatch/,
  );
  assert.throws(
    () => resolveSolutionForCustomer(pkgV1, {
      format: 'mdn-solution-overlay-v1',
      customerId: 'customer-x',
      parameters: { currency: 'USD', crmConnectionRef: 'c1', undeclared: true },
    }),
    /Unknown overlay parameter/,
  );
  assert.throws(
    () => resolveSolutionForCustomer(pkgV1, {
      format: 'mdn-solution-overlay-v1',
      customerId: 'customer-x',
      parameters: { currency: 'USD', crmConnectionRef: 'c1' },
      dataConnections: [{ name: 'c1', kind: 'file_csv', datasource: 'CrmFeed', config: { path: 'a.csv' } }],
      pipelineInputOverrides: { accounts: { connectionNames: { raw: 'c1' } } },
      extraRequiredPolicies: [{ policy: 'semantic_signoff', evaluatorKind: 'static_check' }],
    }),
    /cannot weaken or change evaluatorKind/,
  );

  const overlayA = {
    format: 'mdn-solution-overlay-v1' as const,
    customerId: 'customer-a',
    parameters: { currency: 'USD', crmConnectionRef: 'cust-a-csv' },
    dataConnections: [
      { name: 'cust-a-csv', kind: 'file_csv' as const, datasource: 'CrmFeed', config: { path: 'a_crm.csv' } },
    ],
    pipelineInputOverrides: {
      accounts: {
        connectionNames: { raw: 'cust-a-csv' },
        columnMappings: {
          acct_code: 'id',
          company_name: 'name',
          annual_usd: 'arrUsd',
        },
      },
    },
  };

  const overlayB = {
    format: 'mdn-solution-overlay-v1' as const,
    customerId: 'customer-b',
    parameters: { currency: 'EUR', minArrAlert: 25000, crmConnectionRef: 'cust-b-csv' },
    dataConnections: [
      { name: 'cust-b-csv', kind: 'file_csv' as const, datasource: 'CrmFeed', config: { path: 'b_crm.csv' } },
    ],
    pipelineInputOverrides: {
      accounts: {
        connectionNames: { raw: 'cust-b-csv' },
        columnMappings: {
          crm_uid: 'id',
          org_title: 'name',
          arr_usd: 'arrUsd',
          segment: 'tier',
        },
      },
    },
    extraRequiredPolicies: [{ policy: 'customer_b_audit', evaluatorKind: 'static_check' as const }],
  };

  // Provision TWO completely isolated customer environments (separate PostgreSQL schemas)
  const envA = await createIsolatedCustomerEnv('custa');
  const envB = await createIsolatedCustomerEnv('custb');
  t.after(envA.close);
  t.after(envB.close);

  const setupOperator = async (env: Awaited<ReturnType<typeof createIsolatedCustomerEnv>>, owner: string) => {
    const tempModel = new Ontology(crmOntologyDoc('1.0.0'));
    await setGrants(env.db, owner, [
      ...businessGrants(tempModel),
      { resource: 'CrmRevenue', permission: 'view_definition' },
      { resource: 'CrmRevenue', permission: 'edit_definition' },
      { resource: 'CrmRevenue', permission: 'manage_definition' },
      { resource: resource('CrmRevenue', 'datasource', 'CrmFeed'), permission: 'ingest_source' },
    ]);
    return Access.load(env.db, { owner, scopes: ['ontology:read', 'ontology:write'] });
  };

  const opA = await setupOperator(envA, 'op-customer-a');
  const opB = await setupOperator(envB, 'op-customer-b');

  const optsA = { allowedInputRoots: [dirA], snapshotStorageRoot: snapA };
  const optsB = { allowedInputRoots: [dirB], snapshotStorageRoot: snapB };
  const installerA = new SolutionInstaller(envA.db, { dataConnections: optsA });
  const installerB = new SolutionInstaller(envB.db, { dataConnections: optsB });

  // Install the EXACT SAME immutable pkgV1 into Customer A and Customer B
  const instA = await installerA.install(opA, envA.metadata, envA.capabilities, envA.publisher, pkgV1, overlayA);
  const instB = await installerB.install(opB, envB.metadata, envB.capabilities, envB.publisher, pkgV1, overlayB);

  assert.equal(instA.installation.packageDigest, instB.installation.packageDigest);
  assert.notEqual(instA.installation.solutionConfigDigest, instB.installation.solutionConfigDigest);
  assert.equal(instA.installation.solutionVersion, '1.0.0');
  assert.equal(instB.installation.solutionVersion, '1.0.0');

  // Run each customer's resolved D1 pipeline against their own CSV snapshot
  const snapARec = await new InputSnapshots(envA.db, optsA).capture(opA, instA.model, {
    connectionName: 'cust-a-csv',
    observedAt: '2026-11-30T07:00:00Z',
  });
  await new Pipelines(envA.db, optsA).run(opA, instA.model, {
    pipelineId: instA.pipelines.accounts!.id,
    inputSnapshots: { raw: snapARec.id },
    observedAt: '2026-11-30T07:01:00Z',
  });
  await drainIndexing(new Indexing(envA.db));

  const snapBRec = await new InputSnapshots(envB.db, optsB).capture(opB, instB.model, {
    connectionName: 'cust-b-csv',
    observedAt: '2026-11-30T07:00:00Z',
  });
  await new Pipelines(envB.db, optsB).run(opB, instB.model, {
    pipelineId: instB.pipelines.accounts!.id,
    inputSnapshots: { raw: snapBRec.id },
    observedAt: '2026-11-30T07:01:00Z',
  });
  await drainIndexing(new Indexing(envB.db));

  // Verify completely isolated customer data mapped cleanly to CustomerAccount
  const accA = await new Objects(envA.db, instA.model, opA).read({ type: 'CustomerAccount', id: 'A-100' });
  assert.equal(accA.properties.name, 'Acme Alpha');
  assert.equal(accA.properties.arrUsd, 120000);

  const graphB = new Objects(envB.db, instB.model, opB);
  const accB = await graphB.read({ type: 'CustomerAccount', id: 'B-900' });
  assert.equal(accB.properties.name, 'Boreal Systems');
  assert.equal(accB.properties.arrUsd, 250000);
  assert.equal(accB.properties.tier, 'strategic');

  // Apply a user_wins manual edit on Customer B's B-900 before upgrading Customer B
  await graphB.edit({ type: 'CustomerAccount', id: 'B-900' }, accB.revision, { arrUsd: 275000 });

  // Upgrade ONLY Customer B to Solution v1.1.0 (mapping score_raw -> healthScore)
  const overlayBV2 = {
    ...overlayB,
    pipelineInputOverrides: {
      accounts: {
        connectionNames: { raw: 'cust-b-csv' },
        columnMappings: {
          crm_uid: 'id',
          org_title: 'name',
          arr_usd: 'arrUsd',
          segment: 'tier',
          score_raw: 'healthScore',
        },
      },
    },
  };
  const prepB = await installerB.prepareUpgrade(opB, envB.metadata, envB.capabilities, envB.publisher, pkgV2, overlayBV2);
  assert.equal(prepB.installation.state, 'upgrade_prepared');
  assert.equal(prepB.bundle.baseBundleDigest, instB.bundle.bundleDigest);

  // Activation of Customer B's upgrade MUST be blocked by D2 gate until all 3 policies pass (2 package + 1 customer_b_audit)
  await assert.rejects(
    () => installerB.activateUpgrade(opB, envB.metadata, envB.capabilities, envB.publisher, prepB.installation.id),
    /Bundle evaluation gate blocked activation/,
  );

  const bundlesB = new CandidateBundles(envB.db, optsB);
  await bundlesB.recordEvaluation(opB, prepB.preparedModel, {
    bundleDigest: prepB.bundle.bundleDigest,
    policy: 'pipeline_sample_diff',
    evaluatorKind: 'pipeline_diff',
    passed: true,
    checks: [{ name: 'diff-ok', passed: true }],
  });
  await bundlesB.recordEvaluation(opB, prepB.preparedModel, {
    bundleDigest: prepB.bundle.bundleDigest,
    policy: 'semantic_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'signoff-ok', passed: true }],
  });
  await bundlesB.recordEvaluation(opB, prepB.preparedModel, {
    bundleDigest: prepB.bundle.bundleDigest,
    policy: 'customer_b_audit',
    evaluatorKind: 'static_check',
    passed: true,
    checks: [{ name: 'audit-ok', passed: true }],
  });

  // Now Customer B upgrade activates cleanly!
  const activatedB = await installerB.activateUpgrade(opB, envB.metadata, envB.capabilities, envB.publisher, prepB.installation.id);
  assert.equal(activatedB.installation.state, 'installed');
  assert.equal(activatedB.installation.solutionVersion, '1.1.0');

  // Prior Customer B v1.0.0 installation is superseded; user_wins edit survived!
  const oldB = await installerB.getInstallation(opB, instB.installation.id);
  assert.equal(oldB.state, 'superseded');
  const accBAfter = await new Objects(envB.db, activatedB.model, opB).read({ type: 'CustomerAccount', id: 'B-900' });
  assert.equal(accBAfter.properties.arrUsd, 275000, 'Customer B user_wins edit must survive upgrade');

  // Customer A stayed completely untouched on v1.0.0!
  const listA = await installerA.listInstallations(opA, { customerId: 'customer-a' });
  assert.equal(listA.length, 1);
  assert.equal(listA[0]!.solutionVersion, '1.0.0');
  assert.equal(listA[0]!.state, 'installed');
  const activeA = await envA.metadata.active();
  assert.equal(activeA.document.version, '1.0.0');
});

test('D4a file-based loadCustomerSolution and Organizations PostgreSQL Owner RLS isolation on solution_installations', async t => {
  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d4a-rls-'));
  const allowedDir = join(workDir, 'allowed');
  const snapDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  writeFileSync(join(allowedDir, 'alpha.csv'), 'id,name,arrUsd,tier\nX-1,Alpha Co,50000,pro\n');
  const pkg = buildCrmSolutionPackage('1.0.0');
  const overlay = {
    format: 'mdn-solution-overlay-v1' as const,
    customerId: 'alpha-org',
    organizationId: 'alpha-org',
    parameters: { currency: 'USD', crmConnectionRef: 'alpha-csv' },
    dataConnections: [
      { name: 'alpha-csv', kind: 'file_csv' as const, datasource: 'CrmFeed', config: { path: 'alpha.csv' } },
    ],
    pipelineInputOverrides: { accounts: { connectionNames: { raw: 'alpha-csv' } } },
  };
  const pkgPath = join(workDir, 'solution.json');
  const overlayPath = join(workDir, 'overlay.json');
  writeFileSync(pkgPath, JSON.stringify(pkg, null, 2));
  writeFileSync(overlayPath, JSON.stringify(overlay, null, 2));

  // Reject relative paths; load cleanly with absolute paths
  await assert.rejects(() => loadCustomerSolution('solution.json', overlayPath), /absolute paths/);
  const loaded = await loadCustomerSolution(pkgPath, overlayPath);
  assert.equal(loaded.resolved.solutionId, 'b2b-crm-revenue');
  assert.equal(loaded.resolved.organizationId, 'alpha-org');

  // Verify PostgreSQL Owner RLS on solution_installations
  const env = await createIsolatedCustomerEnv('rls');
  const rlsRole = `rls_d4a_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  let isolatedDb: Database | undefined;
  t.after(async () => {
    if (isolatedDb) await isolatedDb.close();
    await env.db.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${env.schema} FROM "${rlsRole}"`).catch(() => {});
    await env.db.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${env.schema} FROM "${rlsRole}"`).catch(() => {});
    await env.db.query(`REVOKE ALL ON SCHEMA ${env.schema} FROM "${rlsRole}"`).catch(() => {});
    await env.db.query(`DROP ROLE IF EXISTS "${rlsRole}"`).catch(() => {});
    await env.close();
  });

  const tempModel = new Ontology(crmOntologyDoc('1.0.0'));
  for (const subject of ['alice', 'outsider']) {
    await setGrants(env.db, subject, [
      ...businessGrants(tempModel),
      { resource: 'CrmRevenue', permission: 'view_definition' },
      { resource: 'CrmRevenue', permission: 'edit_definition' },
      { resource: 'CrmRevenue', permission: 'manage_definition' },
      { resource: resource('CrmRevenue', 'datasource', 'CrmFeed'), permission: 'ingest_source' },
    ]);
  }
  const orgs = new Organizations(env.db);
  const aliceAdmin = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
  await orgs.create(aliceAdmin, {
    id: 'alpha-org',
    displayName: 'Alpha Org',
    members: [{ memberOwner: 'alice', role: 'editor' }],
  });

  await installOwnerIsolation(env.db);
  await env.db.query(`
    CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'rls-secret' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${env.schema} TO "${rlsRole}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${env.schema} TO "${rlsRole}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${env.schema} TO "${rlsRole}";
  `);
  // Upgrade an existing RLS-enabled installation whose operator granted table privileges at provisioning time.
  await env.db.query(`DROP TABLE ${env.schema}.solution_install_jobs`);
  await upgradePublicationStorage(env.db, { mode: 'online' });
  const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  rlsUrl.username = rlsRole;
  rlsUrl.password = 'rls-secret';
  isolatedDb = new Database(rlsUrl.toString(), env.schema, env.db.runtimeId, undefined, true);
  await assertOwnerIsolation(isolatedDb);

  const aliceOrg = (await isolatedDb.withOwner('alice', () =>
    Access.load(isolatedDb!, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] }),
  )).forOrganization('alpha-org');
  const installerRls = new SolutionInstaller(isolatedDb, {
    dataConnections: { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapDir },
  });
  const installed = await installerRls.install(
    aliceOrg,
    env.metadata,
    env.capabilities,
    env.publisher,
    loaded.pkg,
    loaded.overlay,
  );
  assert.equal(installed.installation.owner, 'org:alpha-org');

  // Outsider sees 0 rows in solution_installations even via raw SQL
  const outsiderCount = await isolatedDb.withOwner('outsider', async () => {
    const res = await isolatedDb!.query<{ cnt: number }>(
      `SELECT count(*)::int AS cnt FROM ${env.schema}.solution_installations`,
    );
    return res.rows[0]!.cnt;
  });
  const outsiderJobs = await isolatedDb.withOwner('outsider', () => isolatedDb!.query(`SELECT * FROM ${env.schema}.solution_install_jobs`));
  assert.equal(outsiderJobs.rowCount, 0);
  assert.equal((await listSolutionInstallJobs(isolatedDb, aliceOrg, 'CrmRevenue'))[0]?.state, 'installed');
  assert.equal(outsiderCount, 0);
});

test('D4a regressions: shared-schema org isolation, staged connection updates, exact bundle binding on activateUpgrade, overlapping column remaps, untyped string policies, and >80-char pipeline names', async t => {
  const workDir = mkdtempSync(join(tmpdir(), 'mdn-d4a-reg-'));
  const allowedDir = join(workDir, 'allowed');
  const snapDir = join(workDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapDir, { recursive: true });
  t.after(() => rmSync(workDir, { recursive: true, force: true }));

  // Overlapping column names: `name` holds the ID, `company_name` holds the company name!
  writeFileSync(join(allowedDir, 'v1.csv'), 'company_name,name,arrUsd,tier\nAcme Corp,ID-42,1000,gold\n');
  writeFileSync(join(allowedDir, 'v2.csv'), 'company_name,name,arrUsd,tier\nAcme V2,ID-42,2000,platinum\n');

  const env = await createIsolatedCustomerEnv('reg');
  t.after(env.close);

  // Build package with:
  // - 75-char pipeline template name (appending customerId would exceed 80 chars without bounding)
  // - Untyped string requiredPolicies: ['semantic_signoff']
  const longTemplateName = 'p'.repeat(75);
  const docV1 = crmOntologyDoc('1.0.0');
  const compiledV1 = new Ontology(docV1);
  const pkgV1 = packageSolution({
    solutionId: 'crm-reg',
    version: '1.0.0',
    description: 'Regression test solution v1',
    ontologyPackage: {
      format: 'eigos-ontology-package-v1',
      ontology: docV1.id,
      version: docV1.version,
      digest: compiledV1.digest,
      document: docV1,
    },
    pipelineTemplates: [
      {
        alias: 'accounts',
        name: longTemplateName,
        version: '1.0.0',
        targetDatasource: 'CrmFeed',
        definition: {
          primaryInput: 'raw',
          inputs: [{ alias: 'raw', connectionName: 'cust-csv' }],
          steps: [
            { id: 'nums', kind: 'normalize', rules: [{ field: 'arrUsd', parseNumber: true }] },
          ],
        },
      },
    ],
    requiredPolicies: ['semantic_signoff'],
  });
  const docV2 = crmOntologyDoc('1.1.0', true);
  const compiledV2 = new Ontology(docV2);
  const pkgV2 = packageSolution({
    solutionId: 'crm-reg',
    version: '1.1.0',
    description: 'Regression test solution v2',
    ontologyPackage: {
      format: 'eigos-ontology-package-v1',
      ontology: docV2.id,
      version: docV2.version,
      digest: compiledV2.digest,
      document: docV2,
    },
    pipelineTemplates: [
      {
        alias: 'accounts',
        name: longTemplateName,
        version: '1.1.0',
        targetDatasource: 'CrmFeed',
        definition: {
          primaryInput: 'raw',
          inputs: [{ alias: 'raw', connectionName: 'cust-csv' }],
          steps: [
            { id: 'nums', kind: 'normalize', rules: [{ field: 'arrUsd', parseNumber: true }] },
          ],
        },
      },
    ],
    requiredPolicies: [{ policy: 'semantic_signoff', evaluatorKind: 'human_signoff' }],
  });

  const opGrants = [
    ...businessGrants(compiledV1),
    { resource: 'CrmRevenue', permission: 'view_definition' as const },
    { resource: 'CrmRevenue', permission: 'edit_definition' as const },
    { resource: 'CrmRevenue', permission: 'manage_definition' as const },
    { resource: resource('CrmRevenue', 'datasource', 'CrmFeed'), permission: 'ingest_source' as const },
  ];
  await setGrants(env.db, 'op-a', opGrants);
  await setGrants(env.db, 'op-b', [
    ...opGrants,
    { resource: 'CrmRevenueBeta', permission: 'view_definition' },
    { resource: 'CrmRevenueBeta', permission: 'edit_definition' },
    { resource: 'CrmRevenueBeta', permission: 'manage_definition' },
    { resource: resource('CrmRevenueBeta', 'object', 'CustomerAccount'), permission: 'view_objects' },
    { resource: resource('CrmRevenueBeta', 'datasource', 'CrmFeed'), permission: 'view_definition' },
    { resource: resource('CrmRevenueBeta', 'datasource', 'CrmFeed'), permission: 'ingest_source' },
    { resource: resource('CrmRevenueBeta', 'source', 'CrmSource'), permission: 'read_source' },
  ]);
  await setGrants(env.db, 'publisher', [
    { resource: 'CrmRevenue', permission: 'view_definition' },
    { resource: 'CrmRevenue', permission: 'edit_definition' },
    { resource: 'CrmRevenue', permission: 'manage_definition' },
    { resource: 'CrmRevenueBeta', permission: 'view_definition' },
    { resource: 'CrmRevenueBeta', permission: 'edit_definition' },
    { resource: 'CrmRevenueBeta', permission: 'manage_definition' },
  ]);
  await env.publisher.refresh();

  const opA = await Access.load(env.db, { owner: 'op-a', scopes: ['ontology:read', 'ontology:write'] });
  const opB = await Access.load(env.db, { owner: 'op-b', scopes: ['ontology:read', 'ontology:write'] });
  const opts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapDir };
  const installer = new SolutionInstaller(env.db, { dataConnections: opts });

  const overlayV1 = {
    format: 'mdn-solution-overlay-v1' as const,
    customerId: 'customer-long-id',
    dataConnections: [
      { name: 'cust-csv', kind: 'file_csv' as const, datasource: 'CrmFeed', config: { path: 'v1.csv' } },
    ],
    pipelineInputOverrides: {
      accounts: {
        connectionNames: { raw: 'cust-csv' },
        // Overlapping mapping: `company_name` -> `name`, `name` -> `id`!
        columnMappings: { company_name: 'name', name: 'id' },
      },
    },
  };

  // 1. P2 untyped string policy + >80-char template name + overlapping column remap all succeed cleanly!
  const instA = await installer.install(opA, env.metadata, env.capabilities, env.publisher, pkgV1, overlayV1);
  assert.ok(instA.pipelines.accounts!.name.length <= 80, 'Generated pipeline name must stay within 80 chars');

  // Verify overlapping column remap preserved original `name` ("ID-42") into `id` and `company_name` ("Acme Corp") into `name`!
  const snap1 = await new InputSnapshots(env.db, opts).capture(opA, instA.model, {
    connectionName: 'cust-csv',
    observedAt: '2026-11-30T09:00:00Z',
  });
  await new Pipelines(env.db, opts).run(opA, instA.model, {
    pipelineId: instA.pipelines.accounts!.id,
    inputSnapshots: { raw: snap1.id },
    observedAt: '2026-11-30T09:01:00Z',
  });
  await drainIndexing(new Indexing(env.db));
  const row = await new Objects(env.db, instA.model, opA).read({ type: 'CustomerAccount', id: 'ID-42' });
  assert.equal(row.properties.name, 'Acme Corp');

  // 2. P1 shared-schema ontology isolation: second customer CANNOT overwrite CrmRevenue in same schema
  await assert.rejects(
    () => installer.install(opB, env.metadata, env.capabilities, env.publisher, pkgV1, {
      ...overlayV1,
      customerId: 'customer-beta',
    }),
    /already published in this schema/,
  );
  // Supplying a distinct overlay.ontologyId succeeds cleanly in the same schema!
  const metaBeta = new Metadata(env.db, 'CrmRevenueBeta');
  const instBeta = await installer.install(opB, metaBeta, env.capabilities, env.publisher, pkgV1, {
    ...overlayV1,
    customerId: 'customer-beta',
    ontologyId: 'CrmRevenueBeta',
  });
  assert.equal(instBeta.installation.ontology, 'CrmRevenueBeta');

  // 3. P1 staged connection changes: prepareUpgrade changing `cust-csv` from v1.csv -> v2.csv MUST NOT overwrite live connection before activation
  const prepV2 = await installer.prepareUpgrade(opA, env.metadata, env.capabilities, env.publisher, pkgV2, {
    ...overlayV1,
    dataConnections: [
      { name: 'cust-csv', kind: 'file_csv' as const, datasource: 'CrmFeed', config: { path: 'v2.csv' } },
    ],
  });
  const liveConnBefore = await (await import('../packages/runtime/data-connections.js')).DataConnections.prototype.get.call(
    new (await import('../packages/runtime/data-connections.js')).DataConnections(env.db, opts),
    opA,
    instA.model,
    'cust-csv',
  );
  assert.equal((liveConnBefore.config as { path: string }).path, 'v1.csv', 'Live connection must NOT be mutated before upgrade activation');

  // 4. P1 exact bundle binding: approving a DIFFERENT bundle for the same release MUST NOT allow prepV2 to activate!
  const bundles = new CandidateBundles(env.db, opts);
  const decoyBundle = await bundles.create(opA, prepV2.preparedModel, {
    name: 'decoy-different-config-bundle',
    ontologyRelease: prepV2.preparedModel.release,
    agentConfigDigest: 'a'.repeat(64),
  });
  assert.notEqual(decoyBundle.bundleDigest, prepV2.bundle.bundleDigest);
  await bundles.recordEvaluation(opA, prepV2.preparedModel, {
    bundleDigest: decoyBundle.bundleDigest,
    policy: 'semantic_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'decoy-approved', passed: true }],
  });

  // Decoy bundle passed, but prepV2's OWN bundle has NOT passed -> activateUpgrade MUST FAIL!
  await assert.rejects(
    () => installer.activateUpgrade(opA, env.metadata, env.capabilities, env.publisher, prepV2.installation.id),
    /semantic_signoff:missing/,
  );

  // Now evaluate prepV2's EXACT bundle -> activateUpgrade SUCCEEDS and applies staged connection v2.csv!
  await bundles.recordEvaluation(opA, prepV2.preparedModel, {
    bundleDigest: prepV2.bundle.bundleDigest,
    policy: 'semantic_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'real-approved', passed: true }],
  });
  const activated = await installer.activateUpgrade(opA, env.metadata, env.capabilities, env.publisher, prepV2.installation.id);
  assert.equal(activated.installation.state, 'installed');

  const { DataConnections } = await import('../packages/runtime/data-connections.js');
  const liveConnAfter = await new DataConnections(env.db, opts).get(opA, activated.model, 'cust-csv');
  assert.equal((liveConnAfter.config as { path: string }).path, 'v2.csv', 'Staged connection must apply after upgrade activation');
});

test('Solution install retries restore one receipt; upgrade publication, connections and policies commit together', async t => {
  const env = await createIsolatedCustomerEnv('installretry');
  t.after(env.close);
  const dir = mkdtempSync(join(tmpdir(), 'mdn-install-retry-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const options = { allowedInputRoots: [dir], snapshotStorageRoot: join(dir, 'snap') };
  const installer = new SolutionInstaller(env.db, { dataConnections: options });
  await setGrants(env.db, 'operator', [
    ...businessGrants(new Ontology(crmOntologyDoc('1.0.0'))),
    { resource: 'CrmRevenue', permission: 'manage_definition' },
    { resource: 'CrmRevenue', permission: 'edit_definition' },
    { resource: resource('CrmRevenue', 'datasource', 'CrmFeed'), permission: 'ingest_source' },
  ]);
  const op = await Access.load(env.db, { owner: 'operator', scopes: ['ontology:read', 'ontology:write'] });
  const overlay = (file: string) => ({
    format: 'mdn-solution-overlay-v1', customerId: 'retry',
    parameters: { currency: 'USD', crmConnectionRef: 'customers' },
    dataConnections: [{ name: 'customers', kind: 'file_csv', datasource: 'CrmFeed', config: { path: file } }],
    pipelineInputOverrides: { accounts: { connectionNames: { raw: 'customers' } } },
  });
  const v1 = buildCrmSolutionPackage('1.0.0');
  const install = () => installer.install(op, env.metadata, env.capabilities, env.publisher, v1, overlay('v1.csv'));
  await assert.rejects(install, /file is unavailable/i);
  await assert.rejects(() => env.metadata.active(), /unavailable/);
  const jobs = () => listSolutionInstallJobs(env.db, op, 'CrmRevenue');
  assert.equal((await jobs())[0]?.state, 'failed');
  assert.equal((await installer.listInstallations(op)).length, 0);
  writeFileSync(join(dir, 'v1.csv'), 'id,name,arrUsd\na,Acme,12\n');
  const [first, retry] = await Promise.all([install(), install()]);
  assert.equal(first.installation.id, retry.installation.id);
  assert.equal((await jobs())[0]?.installationId, first.installation.id);
  assert.equal((await installer.listInstallations(op)).length, 1);
  await assert.rejects(() => installer.install(op, env.metadata, env.capabilities, env.publisher, v1, {
    ...overlay('v1.csv'), customerId: 'other',
  }), /already published/);

  const v2 = buildCrmSolutionPackage('1.1.0', true);
  const config = { ...overlay('v2.csv'), extraRequiredPolicies: [{ policy: 'new_policy', evaluatorKind: 'static_check' }] };
  writeFileSync(join(dir, 'v2.csv'), 'id,name,arrUsd\na,Acme,13\n');
  const prepare = () => installer.prepareUpgrade(op, env.metadata, env.capabilities, env.publisher, v2, config);
  const [pending, secondPreparation] = await Promise.all([prepare(), prepare()]);
  assert.equal(secondPreparation.installation.id, pending.installation.id);
  const bundles = new CandidateBundles(env.db, options);
  const gate = await bundles.evaluateGate(op, pending.preparedModel, pending.bundle.bundleDigest);
  assert.ok(gate.policies.some(item => item.policy === 'new_policy' && item.status === 'missing'));
  assert.ok(!(await bundles.getPolicy(op, first.model)).some(p => p.policy === 'new_policy'));
  await assert.rejects(() => env.metadata.activate(pending.preparedModel.release, env.capabilities, env.publisher), /prepared installation/);
  for (const p of pending.resolved.requiredPolicies) {
    await bundles.recordEvaluation(op, pending.preparedModel, {
      bundleDigest: pending.bundle.bundleDigest, policy: p.policy, evaluatorKind: p.evaluatorKind, passed: true,
      checks: [{ name: 'test-check', passed: true }],
    });
  }
  // Fail the last receipt write after the catalog pointer and connection update have both run.
  await env.db.query(`CREATE FUNCTION ${env.schema}.fail_solution_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'injected receipt failure'; END $$;
    CREATE TRIGGER fail_solution_receipt BEFORE UPDATE ON ${env.schema}.solution_installations
    FOR EACH ROW WHEN (NEW.state='installed') EXECUTE FUNCTION ${env.schema}.fail_solution_receipt()`);
  const activate = () => installer.activateUpgrade(op, env.metadata, env.capabilities, env.publisher, pending.installation.id);
  await assert.rejects(activate, /injected receipt failure/);
  assert.equal((await env.metadata.active()).release, first.model.release);
  assert.equal((await installer.getInstallation(op, first.installation.id)).state, 'installed');
  assert.equal((await installer.getInstallation(op, pending.installation.id)).state, 'upgrade_prepared');
  const connection = await new DataConnections(env.db, options).get(op, first.model, 'customers');
  assert.equal((connection.config as {path:string}).path, 'v1.csv');
  assert.ok(!(await bundles.getPolicy(op, first.model)).some(p => p.policy === 'new_policy'));
  await env.db.query(`DROP TRIGGER fail_solution_receipt ON ${env.schema}.solution_installations`);
  const [activated, repeated] = await Promise.all([activate(), activate()]);
  assert.equal(activated.installation.id, repeated.installation.id);
  assert.equal((await env.metadata.active()).release, pending.preparedModel.release);
  assert.ok((await bundles.getPolicy(op, activated.model)).some(p => p.policy === 'new_policy'));
  assert.equal((await installer.listInstallations(op)).filter(x => x.state === 'installed').length, 1);
});

test('legacy receiptless publication needs an operator-pinned reconciliation and preserves its release', async t => {
  const env = await createIsolatedCustomerEnv('legacysolution');
  t.after(env.close);
  const dir = mkdtempSync(join(tmpdir(), 'mdn-legacy-install-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const pkg = buildCrmSolutionPackage('1.0.0');
  const overlay = {
    format: 'mdn-solution-overlay-v1', customerId: 'old-customer', parameters: { currency: 'USD', crmConnectionRef: 'crm' },
    dataConnections: [{ name: 'crm', kind: 'file_csv', datasource: 'CrmFeed', config: { path: 'customers.csv' } }],
    pipelineInputOverrides: { accounts: { connectionNames: { raw: 'crm' } } },
  };
  const installer = new SolutionInstaller(env.db, { dataConnections: { allowedInputRoots: [dir], snapshotStorageRoot: dir } });
  const resolved = resolveSolutionForCustomer(pkg, overlay);
  const model = await env.metadata.publish(resolved.resolvedDocument, env.capabilities, env.publisher);
  writeFileSync(join(dir, 'customers.csv'), 'id,name,arrUsd\na,Acme,12\n');
  await setGrants(env.db, 'operator', [
    ...businessGrants(new Ontology(crmOntologyDoc('1.0.0'))),
    { resource: 'CrmRevenue', permission: 'manage_definition' },
    { resource: 'CrmRevenue', permission: 'edit_definition' },
    { resource: resource('CrmRevenue', 'datasource', 'CrmFeed'), permission: 'ingest_source' },
  ]);
  const op = await Access.load(env.db, { owner: 'operator', scopes: ['ontology:read', 'ontology:write'] });
  await assert.rejects(() => installer.install(op, env.metadata, env.capabilities, env.publisher, pkg, overlay), /already published/);
  const recover = (release: string) => installer.reconcileLegacyInstall(op, env.metadata, env.capabilities, env.publisher, pkg, overlay, release);
  await assert.rejects(() => recover('0'.repeat(64)), /release changed/);
  const recovered = await recover(model.release);
  assert.equal(recovered.model.release, model.release);
  assert.equal((await recover(model.release)).installation.id, recovered.installation.id);
});
