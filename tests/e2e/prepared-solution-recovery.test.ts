import assert from 'node:assert/strict';
import { createHash, generateKeyPairSync, randomUUID, sign, verify } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import type { OntologyDocument } from '../../packages/ontology/schema.js';
import { OntologyClient, OntologyHttpError } from '../../packages/sdk/client.js';

const ontology = 'RecoveryExtensionFixture';
const owner = { owner: 'maintenance-actor', scopes: ['ontology:read', 'ontology:write'] };
const alternate = { ...owner, owner: 'other-tenant' };
const scope = { ontology, owner: owner.owner, customerId: 'fixture-customer', solutionId: 'fixture-workshop' };
const overlay = { format: 'mdn-solution-overlay-v1', customerId: scope.customerId };
const hash = (data: Buffer | string) => createHash('sha256').update(data).digest('hex');
const engineRoot = resolve(process.env.FOUNDRY_TEST_PREPARED_ENGINE_ROOT ?? 'dist/engine');
const load = <T>(path: string): Promise<T> => import(pathToFileURL(join(engineRoot, path)).href);

test('unchanged Engine reuses a signed prepared receipt and rejects competing native prepares under the publication lock', async t => {
  const [
    { Database }, { initializeDatabase }, { Metadata }, { Ontology }, { loadInstallation }, { SolutionInstaller, packageSolution },
    { trialScenariosSchema }, { Access, businessGrants, setGrants }, { Objects }, { digest },
    { createHostApp }, { readConfig },
  ] = await Promise.all([
    load<typeof import('../../packages/runtime/database.js')>('packages/runtime/database.js'),
    load<typeof import('../../packages/runtime/schema.js')>('packages/runtime/schema.js'),
    load<typeof import('../../packages/runtime/metadata.js')>('packages/runtime/metadata.js'),
    load<typeof import('../../packages/ontology/model.js')>('packages/ontology/model.js'),
    load<typeof import('../../packages/runtime/installation.js')>('packages/runtime/installation.js'),
    load<typeof import('../../packages/runtime/solution-packages.js')>('packages/runtime/solution-packages.js'),
    load<typeof import('../../packages/runtime/scenario-evaluation.js')>('packages/runtime/scenario-evaluation.js'),
    load<typeof import('../../packages/runtime/access.js')>('packages/runtime/access.js'),
    load<typeof import('../../packages/runtime/objects.js')>('packages/runtime/objects.js'),
    load<typeof import('../../packages/core/identity.js')>('packages/core/identity.js'),
    load<typeof import('../../apps/gateway/host.js')>('apps/gateway/host.js'),
    load<typeof import('../../packages/core/config.js')>('packages/core/config.js'),
  ]);
  const { withPreparedSolutionRecovery } = await import(pathToFileURL(resolve('scripts/prepared-solution-recovery.mjs')).href);
  const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  assert.equal(url.hostname, '127.0.0.1');
  assert.equal(url.password, 'synthetic-only');
  const engineCoreDigest: string = JSON.parse(await readFile(join(engineRoot, 'implementation.json'), 'utf8')).digest;
  const root = await mkdtemp(join(tmpdir(), 'foundry-prepared-recovery-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  const document = (version: string): OntologyDocument => ({
    id: ontology, version,
    objectTypes: [{
      apiName: 'Case', displayName: 'Case', description: 'Synthetic case', primaryKey: 'id', titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
      }, interfaces: {},
    }],
    interfaceTypes: [], linkTypes: [], dataSources: [], actionTypes: [],
    functionTypes: [{
      apiName: 'ReadCase', description: 'Offline case reader', parameters: { type: 'object',
        properties: { item: { type: 'object' } }, required: ['item'] },
      returns: { type: 'object', properties: { name: { type: 'string' } }, required: ['name'] },
    }],
  });
  const old = document('0.8.1'), candidate = document('0.8.3'), competing = document('0.8.4');
  const bundle = (doc: OntologyDocument) => ({
    format: 'eigos-ontology-package-v1' as const, ontology, version: doc.version, digest: new Ontology(doc).digest, document: doc,
  });
  const sealed = (doc: OntologyDocument) => packageSolution({
    solutionId: scope.solutionId, version: doc.version, description: 'Synthetic sealed Solution', ontologyPackage: bundle(doc),
  });
  const implementation = `export function register() {
    const read = async ({ item }, { objects }) => ({ name: (await objects.read(item)).properties.name });
    read.scenarioEvaluation = true;
    return { handlers: new Map([['ReadCase', read]]) };
  }`;
  const manifestPath = join(root, 'installation.json');
  await writeFile(join(root, 'implementation.mjs'), implementation);
  await writeFile(join(root, 'ontology.json'), JSON.stringify(bundle(candidate)));
  await writeFile(manifestPath, JSON.stringify({
    format: 'ontology-installation-v1', definition: 'ontology.json', definitionDigest: bundle(candidate).digest,
    implementation: { file: 'implementation.mjs', sha256: hash(implementation) },
  }));
  const installation = await loadInstallation(manifestPath);
  const runtimeId = installation.runtimeId(engineCoreDigest);
  const signedArtifact = () => Buffer.from(JSON.stringify({
    packageDigest: sealed(candidate).packageDigest, runtimeId, engineCoreDigest, implementation: hash(implementation),
  }));
  const signed = signedArtifact();
  const publisher = generateKeyPairSync('ed25519');
  const signature = sign(null, signed, publisher.privateKey);

  const schema = 'eigos_prepared_' + randomUUID().replaceAll('-', '');
  const db = new Database(url.href, schema, runtimeId);
  const reader = new Database(url.href, schema, runtimeId);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA ${db.schema} CASCADE`); }
    finally { await Promise.all([db.close(), reader.close()]); }
  });
  await initializeDatabase(db);
  const bindings = installation.assemble(db);
  const meta = new Metadata(db, ontology);
  const observed = new Metadata(reader, ontology);
  const grants = [...businessGrants(new Ontology(old)), { resource: ontology, permission: 'edit_definition' as const },
    { resource: ontology, permission: 'manage_definition' as const }];
  for (const actor of [owner, alternate]) await setGrants(db, actor.owner, grants);
  const access = await Access.load(db, owner);
  const independent = await Access.load(reader, owner);
  const dataConnections = { allowedInputRoots: [root], snapshotStorageRoot: root };
  const native = new SolutionInstaller(db, { dataConnections });
  const original = await native.install(access, meta, bindings, access, sealed(old), overlay);
  const item = { type: 'Case', id: 'preserved' };
  await new Objects(db, original.model, access).create(item, { id: item.id, name: 'Retained case' });
  await db.query(`INSERT INTO ${db.schema}.object_rules(id,owner,ontology,name,body,revision,enabled)
    VALUES($1,$2,$3,'Synthetic rule','{}',3,false)`, [randomUUID(), owner.owner, ontology]);
  const rules = async () => (await reader.query(`SELECT * FROM ${reader.schema}.object_rules WHERE ontology=$1`, [ontology])).rows;
  const beforeRules = await rules();
  const config = readConfig({ DATABASE_URL: url.href, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: randomUUID() });
  const verifyToken = async (token: string) => token === 'other-tenant' ? alternate : owner;
  async function listen(runtime: typeof bindings, database = db) {
    const { app } = createHostApp(config, database, runtime, ontology, verifyToken, undefined, { dataConnections });
    const server = app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => new Promise<void>(done => server.close(() => done())));
    const baseUrl = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
    return (token = 'maintenance-actor') => new OntologyClient({ baseUrl, token, ontology });
  }

  // The ordinary native Engine prepares and trials before the extension is loaded.
  const sdk = (await listen(bindings))();
  const metric = { name: 'Read', function: 'ReadCase', input: { item: { input: 'item' } }, path: ['name'] };
  const trial = trialScenariosSchema.parse({
    cases: [{ name: 'CaseA', inputs: { item }, evidence: [{ object: item, revision: 1 }] }],
    variants: [{ name: 'First', steps: [] }, { name: 'Second', steps: [] }], metrics: [metric],
  });
  const suite = await sdk.service<{ id: string; revision: number }>('save_evaluation_suite', {
    requestId: 'fixture-suite', name: 'Fixture suite', trial,
  });
  const guard = {
    evaluationPlanDigest: digest('approved plan'), evaluationPolicyDigest: digest(await sdk.service('get_bundle_policy', {})),
    evaluationSuites: [{ ...suite, trialDigest: digest(trial) }],
  };
  const prepared = await native.prepareUpgrade(access, meta, bindings, access, sealed(candidate), overlay, guard);
  assert.equal(prepared.preparedModel.runtimeId, runtimeId);
  const triple = { installationId: prepared.installation.id, release: prepared.preparedModel.release, bundleDigest: prepared.bundle.bundleDigest };
  const { evidenceId } = await sdk.service<{ evidenceId: string }>('trial_candidate_scenarios', { release: triple.release,
    installationId: triple.installationId, suite });
  const request = { ...triple, evaluationEvidenceIds: [evidenceId] };

  const options = { engineRoot, engineCoreDigest, scope, dataConnections };
  await assert.rejects(withPreparedSolutionRecovery(bindings, { ...options, engineCoreDigest: 'f'.repeat(64) }), /core identity/);
  const recoveryBindings = await withPreparedSolutionRecovery(bindings, options);
  const maintenance = await listen(recoveryBindings);
  const recovery = maintenance();
  const capability = await recovery.service('prepared_solution_recovery_capability', {});
  assert.deepEqual(capability, {
    contract: 'prepared-solution-recovery-v1', ...scope, actor: owner.owner, runtimeId,
    release: original.model.release, engineCoreDigest,
    supportsSupersedePrepared: true,
    operations: ['prepared_solution_recovery_capability', 'activate_prepared_solution_recovery', 'supersede_prepared_solution_upgrade'],
  });
  const reason = (error: unknown): error is OntologyHttpError => error instanceof OntologyHttpError && error.status === 409
    && (error.detail as { reason?: string })?.reason === 'SOLUTION_PREPARED_RECOVERY_CONFLICT';
  type Activation = { installation: { id: string; state: string }; ontologyRelease: string };
  const activate = (input = request) => recovery.service<Activation>('activate_prepared_solution_recovery', input);
  await assert.rejects(activate({ ...request, bundleDigest: 'a'.repeat(64) }), reason);
  await assert.rejects(maintenance(alternate.owner).service('activate_prepared_solution_recovery', request), { status: 403 });
  await assert.rejects(sdk.service('prepared_solution_recovery_capability', {}), { status: 404 });

  const publicationState = async () => reader.transaction(tx => Promise.all(
    ['ontology', 'releases', 'solution_installations', 'candidate_bundles', 'bundle_activation_receipts', 'object_rules']
      .map(async table => (await reader.query(`SELECT to_jsonb(row) AS body FROM ${reader.schema}.${table} AS row ORDER BY body`, [], tx)).rows),
  ));
  const beforePublication = await publicationState();
  for (const isolation of ['read uncommitted', 'repeatable read', 'serializable']) {
    const configured = new URL(url);
    configured.searchParams.set('options', `-c default_transaction_isolation=${isolation.replace(' ', '\\ ')}`);
    const blockedDb = new Database(configured.href, schema, runtimeId);
    t.after(() => blockedDb.close());
    const blocked = (await listen(recoveryBindings, blockedDb))();
    const isolationConflict = (error: unknown) => reason(error)
      && error.message.includes(`READ COMMITTED on the maintenance connection (observed: ${isolation})`);
    await assert.rejects(blocked.service('prepared_solution_recovery_capability', {}), isolationConflict);
    await assert.rejects(blocked.service('activate_prepared_solution_recovery', request), isolationConflict);
    assert.deepEqual(await publicationState(), beforePublication);
  }

  const competingMeta = new Metadata(db, ontology);
  const transaction = competingMeta.publicationTransaction.bind(competingMeta);
  let preparedUnderLock!: () => void, releaseCompeting!: () => void;
  const holding = new Promise<void>(done => { preparedUnderLock = done; });
  const releaseLock = new Promise<void>(done => { releaseCompeting = done; });
  competingMeta.publicationTransaction = (tenant, actor, run, snapshot) => transaction(tenant, actor, async (tx, catalog) => {
    const result = await run(tx, catalog);
    preparedUnderLock();
    await releaseLock;
    return result;
  }, snapshot);
  const another = native.prepareUpgrade(access, competingMeta, bindings, access, sealed(competing), overlay, guard);
  void another.catch(() => {});
  await Promise.race([holding, another]);
  const rejected = assert.rejects(activate(), reason);
  try {
    // Confirm a second publisher connection is queued at the native advisory lock.
    let queued = false;
    for (let attempt = 0; attempt < 100 && !queued; attempt++) {
      queued = Boolean((await reader.query(
        `SELECT 1 FROM pg_locks CROSS JOIN (SELECT hashtextextended($1,0) AS key) expected
         WHERE locktype='advisory' AND NOT granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
           AND objsubid=1 AND classid::bigint=((key >> 32) & 4294967295) AND objid::bigint=(key & 4294967295)`,
        [reader.lockKey('publication', ontology)],
      )).rowCount);
      if (!queued) await new Promise(resolve => setTimeout(resolve, 10));
    }
    assert.equal(queued, true);
  } finally { releaseCompeting(); }
  const competingReceipt = await another;
  await rejected;
  assert.equal((await observed.active()).release, original.model.release);
  assert.deepEqual(await sdk.getSolutionInstallation(original.installation.id), original.installation);
  assert.deepEqual(await sdk.getSolutionInstallation(prepared.installation.id), prepared.installation);
  assert.deepEqual(await rules(), beforeRules);
  assert.equal((await new Objects(reader, await observed.active(), independent).read(item)).properties.name, 'Retained case');

  // Synthetic unrelated pending rows exercise each uniqueness scope predicate in the same storage.
  for (const different of [[alternate.owner, scope.customerId, scope.solutionId, ontology],
    [owner.owner, 'other-customer', scope.solutionId, ontology], [owner.owner, scope.customerId, 'other-solution', ontology],
    [owner.owner, scope.customerId, scope.solutionId, 'OtherOntology']]) {
    await db.query(`INSERT INTO ${db.schema}.solution_installations
      (id,owner,customer_id,solution_id,ontology,solution_version,package_digest,overlay_digest,
       solution_config_digest,ontology_release,bundle_digest,state,details,installed_by)
      SELECT $2,$3,$4,$5,$6,solution_version,package_digest,overlay_digest,$7,
             ontology_release,bundle_digest,state,details,installed_by FROM ${db.schema}.solution_installations WHERE id=$1`,
    [competingReceipt.installation.id, randomUUID(), ...different, digest(different)]);
  }
  await assert.rejects(activate(), reason);
  await db.query(`UPDATE ${db.schema}.solution_installations SET state='superseded' WHERE id=$1`, [competingReceipt.installation.id]);
  const recovered = await activate();
  assert.equal(recovered.installation.id, prepared.installation.id);
  assert.equal(recovered.installation.state, 'installed');
  assert.equal((await sdk.getSolutionInstallation<{ state: string }>(original.installation.id)).state, 'superseded');
  assert.deepEqual(await activate(), recovered);
  assert.deepEqual(await sdk.activateSolutionUpgrade({ installationId: triple.installationId, evaluationEvidenceIds: [evidenceId] }), recovered);
  assert.equal((await observed.active()).release, triple.release);
  assert.equal((await observed.active()).runtimeId, runtimeId);
  assert.equal((await new Objects(reader, await observed.active(), independent).read(item)).properties.name, 'Retained case');
  assert.deepEqual(await rules(), beforeRules);
  assert.deepEqual(signedArtifact(), signed);
  assert.equal(verify(null, signedArtifact(), publisher.publicKey, signature), true);

  const ordinary = await recovery.prepareSolutionUpgrade<Activation>({ package: sealed(competing), overlay });
  const subsequent = await recovery.activateSolutionUpgrade<Activation>(ordinary.installation.id);
  assert.equal(subsequent.installation.state, 'installed');
  assert.equal((await observed.active()).release, subsequent.ontologyRelease);
});

test('supersede_prepared_solution_upgrade fails closed on all negative cases and completes the Blocker 2 stale-suite re-prepare flow on unchanged Engine', async t => {
  const [
    { Database }, { initializeDatabase }, { Metadata }, { Ontology }, { loadInstallation }, { SolutionInstaller, packageSolution },
    { trialScenariosSchema }, { Access, businessGrants, setGrants }, { Objects }, { digest },
    { createHostApp }, { readConfig }, { installOwnerIsolation },
  ] = await Promise.all([
    load<typeof import('../../packages/runtime/database.js')>('packages/runtime/database.js'),
    load<typeof import('../../packages/runtime/schema.js')>('packages/runtime/schema.js'),
    load<typeof import('../../packages/runtime/metadata.js')>('packages/runtime/metadata.js'),
    load<typeof import('../../packages/ontology/model.js')>('packages/ontology/model.js'),
    load<typeof import('../../packages/runtime/installation.js')>('packages/runtime/installation.js'),
    load<typeof import('../../packages/runtime/solution-packages.js')>('packages/runtime/solution-packages.js'),
    load<typeof import('../../packages/runtime/scenario-evaluation.js')>('packages/runtime/scenario-evaluation.js'),
    load<typeof import('../../packages/runtime/access.js')>('packages/runtime/access.js'),
    load<typeof import('../../packages/runtime/objects.js')>('packages/runtime/objects.js'),
    load<typeof import('../../packages/core/identity.js')>('packages/core/identity.js'),
    load<typeof import('../../apps/gateway/host.js')>('apps/gateway/host.js'),
    load<typeof import('../../packages/core/config.js')>('packages/core/config.js'),
    load<typeof import('../../packages/runtime/owner-isolation.js')>('packages/runtime/owner-isolation.js'),
  ]);
  const { withPreparedSolutionRecovery } = await import(pathToFileURL(resolve('scripts/prepared-solution-recovery.mjs')).href);
  const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  assert.equal(url.hostname, '127.0.0.1');
  assert.equal(url.password, 'synthetic-only');
  const engineCoreDigest: string = JSON.parse(await readFile(join(engineRoot, 'implementation.json'), 'utf8')).digest;
  const root = await mkdtemp(join(tmpdir(), 'foundry-supersede-prepared-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  const document = (version: string): OntologyDocument => ({
    id: ontology, version,
    objectTypes: [{
      apiName: 'Case', displayName: 'Case', description: 'Synthetic case', primaryKey: 'id', titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
      }, interfaces: {},
    }],
    interfaceTypes: [], linkTypes: [], dataSources: [], actionTypes: [],
    functionTypes: [{
      apiName: 'ReadCase', description: 'Offline case reader', parameters: { type: 'object',
        properties: { item: { type: 'object' } }, required: ['item'] },
      returns: { type: 'object', properties: { name: { type: 'string' } }, required: ['name'] },
    }],
  });
  const old = document('0.8.1'), candidate = document('0.8.3'), competing = document('0.8.4');
  const bundle = (doc: OntologyDocument) => ({
    format: 'eigos-ontology-package-v1' as const, ontology, version: doc.version, digest: new Ontology(doc).digest, document: doc,
  });
  const sealed = (doc: OntologyDocument) => packageSolution({
    solutionId: scope.solutionId, version: doc.version, description: 'Synthetic sealed Solution', ontologyPackage: bundle(doc),
  });
  const implementation = `export function register() {
    const read = async ({ item }, { objects }) => ({ name: (await objects.read(item)).properties.name });
    read.scenarioEvaluation = true;
    return { handlers: new Map([['ReadCase', read]]) };
  }`;
  const manifestPath = join(root, 'installation.json');
  await writeFile(join(root, 'implementation.mjs'), implementation);
  await writeFile(join(root, 'ontology.json'), JSON.stringify(bundle(candidate)));
  await writeFile(manifestPath, JSON.stringify({
    format: 'ontology-installation-v1', definition: 'ontology.json', definitionDigest: bundle(candidate).digest,
    implementation: { file: 'implementation.mjs', sha256: hash(implementation) },
  }));
  const installation = await loadInstallation(manifestPath);
  const runtimeId = installation.runtimeId(engineCoreDigest);
  const signedCandidatePackage = sealed(candidate);
  const signedArtifact = () => Buffer.from(JSON.stringify({
    packageDigest: signedCandidatePackage.packageDigest, runtimeId, engineCoreDigest, implementation: hash(implementation),
  }));
  const signed = signedArtifact();
  const publisher = generateKeyPairSync('ed25519');
  const signature = sign(null, signed, publisher.privateKey);

  const schema = 'eigos_supersede_' + randomUUID().replaceAll('-', '');
  const db = new Database(url.href, schema, runtimeId);
  const reader = new Database(url.href, schema, runtimeId);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA ${db.schema} CASCADE`); }
    finally { await Promise.all([db.close(), reader.close()]); }
  });
  await initializeDatabase(db);
  const bindings = installation.assemble(db);
  const meta = new Metadata(db, ontology);
  const observed = new Metadata(reader, ontology);
  const grants = [...businessGrants(new Ontology(old)), { resource: ontology, permission: 'edit_definition' as const },
    { resource: ontology, permission: 'manage_definition' as const }];
  for (const actor of [owner, alternate]) await setGrants(db, actor.owner, grants);
  const access = await Access.load(db, owner);
  const independent = await Access.load(reader, owner);
  const dataConnections = { allowedInputRoots: [root], snapshotStorageRoot: root };
  const native = new SolutionInstaller(db, { dataConnections });
  const original = await native.install(access, meta, bindings, access, sealed(old), overlay);
  const item = { type: 'Case', id: 'preserved' };
  await new Objects(db, original.model, access).create(item, { id: item.id, name: 'Retained case r1' });
  await db.query(`INSERT INTO ${db.schema}.object_rules(id,owner,ontology,name,body,revision,enabled)
    VALUES($1,$2,$3,'Synthetic rule','{}',3,false)`, [randomUUID(), owner.owner, ontology]);
  const rules = async () => (await reader.query(`SELECT * FROM ${reader.schema}.object_rules WHERE ontology=$1`, [ontology])).rows;
  const beforeRules = await rules();

  const config = readConfig({ DATABASE_URL: url.href, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: randomUUID() });
  const verifyToken = async (token: string) => token === 'other-tenant' ? alternate : owner;
  async function listen(runtime: typeof bindings, database = db) {
    const { app } = createHostApp(config, database, runtime, ontology, verifyToken, undefined, { dataConnections });
    const server = app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => new Promise<void>(done => server.close(() => done())));
    const baseUrl = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
    return (token = 'maintenance-actor') => new OntologyClient({ baseUrl, token, ontology });
  }

  const sdk = (await listen(bindings))();
  const recoveryBindings = await withPreparedSolutionRecovery(bindings, { engineRoot, engineCoreDigest, scope, dataConnections });
  const maintenance = await listen(recoveryBindings);
  const recovery = maintenance();

  const publicationState = async () => reader.transaction(tx => Promise.all(
    ['ontology', 'releases', 'solution_installations', 'candidate_bundles', 'bundle_activation_receipts', 'object_rules']
      .map(async tbl => (await reader.query(`SELECT to_jsonb(row) AS body FROM ${reader.schema}.${tbl} AS row ORDER BY body`, [], tx)).rows),
  ));

  const recoveryConflict = (error: unknown): error is OntologyHttpError =>
    error instanceof OntologyHttpError && error.status === 409
    && (error.detail as { reason?: string })?.reason === 'SOLUTION_PREPARED_RECOVERY_CONFLICT';
  const staleEvaluation = (error: unknown): error is OntologyHttpError =>
    error instanceof OntologyHttpError && error.status === 409
    && (error.detail as { reason?: string })?.reason === 'SOLUTION_EVALUATION_STALE';

  type PreparedHttp = {
    installation: {
      id: string; state: string; ontologyRelease: string; bundleDigest: string | null;
      details: { evaluationGuard?: { evaluationPlanDigest: string }; supersededPrepared?: Record<string, unknown>; rollback?: unknown };
    };
    preparedRelease: string;
    bundleDigest: string;
  };
  type SupersedeReceipt = {
    superseded: boolean;
    idempotent: boolean;
    installationId: string;
    release: string;
    bundleDigest: string;
    expectedEvaluationPlanDigest: string;
    supersededPrepared: {
      supersededAt: string;
      reason: string;
      approvedBy: string | null;
      actor: string;
      expectedEvaluationPlanDigest: string;
      previousState: string;
    };
    installation: PreparedHttp['installation'];
  };
  type Activation = { installation: { id: string; state: string }; ontologyRelease: string };

  // Advance an evaluation suite to revision 3 (pinning Case/preserved at object revision 1).
  const metric = { name: 'Read', function: 'ReadCase', input: { item: { input: 'item' } }, path: ['name'] };
  const buildTrial = (objectRevision: number, label: string) => trialScenariosSchema.parse({
    cases: [{ name: label, inputs: { item }, evidence: [{ object: item, revision: objectRevision }] }],
    variants: [{ name: 'First', steps: [] }, { name: 'Second', steps: [] }], metrics: [metric],
  });
  const suiteReqId = 'mdn-seo-geo-suite';
  const trialR1 = buildTrial(1, 'CaseRev1A');
  const suiteR1 = await sdk.service<{ id: string; revision: number }>('save_evaluation_suite', {
    requestId: suiteReqId, name: 'MDN_SEO_GEO_Evaluation_Suite', trial: trialR1,
  });
  const trialR2 = buildTrial(1, 'CaseRev1B');
  const suiteR2 = await sdk.service<{ id: string; revision: number }>('save_evaluation_suite', {
    id: suiteR1.id, revision: suiteR1.revision, requestId: suiteReqId, name: 'MDN_SEO_GEO_Evaluation_Suite', trial: trialR2,
  });
  const trialR3 = buildTrial(1, 'CaseRev1C');
  const suiteR3 = await sdk.service<{ id: string; revision: number }>('save_evaluation_suite', {
    id: suiteR2.id, revision: suiteR2.revision, requestId: suiteReqId, name: 'MDN_SEO_GEO_Evaluation_Suite', trial: trialR3,
  });
  assert.equal(suiteR3.revision, 3);
  const policyDigest = digest(await sdk.service('get_bundle_policy', {}));
  const guardR3 = {
    evaluationPlanDigest: digest('approved plan r3'),
    evaluationPolicyDigest: policyDigest,
    evaluationSuites: [{ ...suiteR3, trialDigest: digest(trialR3) }],
  };

  // 1. Prepare upgrade pinning suite r3 via native prepare_solution_upgrade.
  const preparedR3 = await sdk.prepareSolutionUpgrade<PreparedHttp>({
    package: signedCandidatePackage, overlay, ...guardR3,
  });
  assert.equal(preparedR3.installation.state, 'upgrade_prepared');
  const { evidenceId: evidenceR3 } = await sdk.service<{ evidenceId: string }>('trial_candidate_scenarios', {
    release: preparedR3.preparedRelease, installationId: preparedR3.installation.id, suite: suiteR3,
  });

  // 2. Advance watched object revision (1 -> 2): native evaluation & activation fail stale, original row untouched.
  await new Objects(db, await meta.active(), access).edit(item, 1, { name: 'Retained case r2' });
  const beforeStaleChecks = await publicationState();
  await assert.rejects(
    recovery.service('activate_prepared_solution_recovery', {
      installationId: preparedR3.installation.id, release: preparedR3.preparedRelease,
      bundleDigest: preparedR3.bundleDigest, evaluationEvidenceIds: [evidenceR3],
    }),
    staleEvaluation,
  );
  await assert.rejects(
    sdk.service('trial_candidate_scenarios', {
      release: preparedR3.preparedRelease, installationId: preparedR3.installation.id, suite: suiteR3,
    }),
    (error: unknown) => error instanceof OntologyHttpError && error.status === 409 && /Trial evidence changed/.test(error.message),
  );
  assert.deepEqual(await publicationState(), beforeStaleChecks);

  // Save suite r4 (pinning object revision 2) and confirm native prepare_solution_upgrade is blocked by r3 slot.
  const trialR4 = buildTrial(2, 'CaseRev2');
  const suiteR4 = await sdk.service<{ id: string; revision: number }>('save_evaluation_suite', {
    id: suiteR3.id, revision: suiteR3.revision, requestId: suiteReqId, name: 'MDN_SEO_GEO_Evaluation_Suite', trial: trialR4,
  });
  assert.equal(suiteR4.revision, 4);
  const guardR4 = {
    evaluationPlanDigest: digest('approved plan r4'),
    evaluationPolicyDigest: policyDigest,
    evaluationSuites: [{ ...suiteR4, trialDigest: digest(trialR4) }],
  };
  await assert.rejects(
    sdk.prepareSolutionUpgrade({ package: signedCandidatePackage, overlay, ...guardR4 }),
    (error: unknown) => error instanceof OntologyHttpError && error.status === 409 && /different evaluation plan/.test(error.message),
  );
  assert.deepEqual(await publicationState(), beforeStaleChecks);

  // --- Negative fail-closed tests for supersede_prepared_solution_upgrade (all must leave 6 tables untouched) ---
  const validSupersedeR3 = {
    installationId: preparedR3.installation.id,
    release: preparedR3.preparedRelease,
    bundleDigest: preparedR3.bundleDigest,
    expectedEvaluationPlanDigest: guardR3.evaluationPlanDigest,
    reason: 'Suite r3 stale after production edits; superseding to prepare r4',
    approvedBy: 'dumdum',
  };

  // Missing / malformed inputs -> 400; nonexistent installationId -> 404.
  for (const invalidInput of [
    {},
    { ...validSupersedeR3, reason: '   ' },
    { ...validSupersedeR3, reason: 'bad\u0000reason' },
    { ...validSupersedeR3, installationId: 'not-a-uuid' },
    { ...validSupersedeR3, expectedEvaluationPlanDigest: 'short' },
    { ...validSupersedeR3, approvedBy: '   ' },
    { ...validSupersedeR3, approvedBy: 'bad\u0000approver' },
    { ...validSupersedeR3, unexpectedExtra: true },
  ]) {
    await assert.rejects(recovery.service('supersede_prepared_solution_upgrade', invalidInput), { status: 400 });
    assert.deepEqual(await publicationState(), beforeStaleChecks);
  }
  await assert.rejects(recovery.service('supersede_prepared_solution_upgrade', {
    ...validSupersedeR3, installationId: randomUUID(),
  }), { status: 404 });
  assert.deepEqual(await publicationState(), beforeStaleChecks);

  // Non-recovery host -> 404.
  await assert.rejects(sdk.service('supersede_prepared_solution_upgrade', validSupersedeR3), { status: 404 });
  assert.deepEqual(await publicationState(), beforeStaleChecks);

  // Cross-tenant -> 403.
  await assert.rejects(maintenance(alternate.owner).service('supersede_prepared_solution_upgrade', validSupersedeR3), { status: 403 });
  assert.deepEqual(await publicationState(), beforeStaleChecks);

  // Non-READ COMMITTED isolation levels -> 409 SOLUTION_PREPARED_RECOVERY_CONFLICT + zero writes.
  for (const isolation of ['read uncommitted', 'repeatable read', 'serializable']) {
    const configured = new URL(url);
    configured.searchParams.set('options', `-c default_transaction_isolation=${isolation.replace(' ', '\\ ')}`);
    const blockedDb = new Database(configured.href, schema, runtimeId);
    t.after(() => blockedDb.close());
    const blocked = (await listen(recoveryBindings, blockedDb))();
    const isolationConflict = (error: unknown) => recoveryConflict(error)
      && error.message.includes(`READ COMMITTED on the maintenance connection (observed: ${isolation})`);
    await assert.rejects(blocked.service('supersede_prepared_solution_upgrade', validSupersedeR3), isolationConflict);
    assert.deepEqual(await publicationState(), beforeStaleChecks);
  }

  // Wrong release / bundleDigest / expectedEvaluationPlanDigest / live baseline installed row -> 409 + zero writes.
  for (const badTarget of [
    { ...validSupersedeR3, release: '1'.repeat(64) },
    { ...validSupersedeR3, bundleDigest: '2'.repeat(64) },
    { ...validSupersedeR3, expectedEvaluationPlanDigest: '3'.repeat(64) },
    {
      ...validSupersedeR3,
      installationId: original.installation.id,
      release: original.model.release,
      bundleDigest: original.bundle.bundleDigest,
    },
  ]) {
    await assert.rejects(recovery.service('supersede_prepared_solution_upgrade', badTarget), recoveryConflict);
    assert.deepEqual(await publicationState(), beforeStaleChecks);
  }

  // Competing second upgrade_prepared under the native publication advisory lock -> queued then 409 + zero writes.
  const competingMeta = new Metadata(db, ontology);
  const origPubTx = competingMeta.publicationTransaction.bind(competingMeta);
  let preparedUnderLock!: () => void, releaseCompeting!: () => void;
  const holding = new Promise<void>(done => { preparedUnderLock = done; });
  const releaseLock = new Promise<void>(done => { releaseCompeting = done; });
  competingMeta.publicationTransaction = (tenant, actor, run, snapshot) => origPubTx(tenant, actor, async (tx, catalog) => {
    const result = await run(tx, catalog);
    preparedUnderLock();
    await releaseLock;
    return result;
  }, snapshot);
  const competingPrepare = native.prepareUpgrade(access, competingMeta, bindings, access, sealed(competing), overlay, guardR3);
  void competingPrepare.catch(() => {});
  await Promise.race([holding, competingPrepare]);
  const queuedSupersede = assert.rejects(recovery.service('supersede_prepared_solution_upgrade', validSupersedeR3), recoveryConflict);
  try {
    let queued = false;
    for (let attempt = 0; attempt < 100 && !queued; attempt++) {
      queued = Boolean((await reader.query(
        `SELECT 1 FROM pg_locks CROSS JOIN (SELECT hashtextextended($1,0) AS key) expected
         WHERE locktype='advisory' AND NOT granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
           AND objsubid=1 AND classid::bigint=((key >> 32) & 4294967295) AND objid::bigint=(key & 4294967295)`,
        [reader.lockKey('publication', ontology)],
      )).rowCount);
      if (!queued) await new Promise(done => setTimeout(done, 10));
    }
    assert.equal(queued, true);
  } finally { releaseCompeting(); }
  const competingReceipt = await competingPrepare;
  await queuedSupersede;
  const afterCompetingState = await publicationState();
  // Confirm zero mutation to preparedR3 and its release/bundle when competing upgrade_prepared exists.
  assert.equal((await sdk.getSolutionInstallation<{ state: string }>(preparedR3.installation.id)).state, 'upgrade_prepared');
  assert.equal((await reader.query(`SELECT state FROM ${reader.schema}.releases WHERE digest=$1`, [preparedR3.preparedRelease])).rows[0]?.state, 'prepared');

  // Synthetic unrelated pending rows across other scope predicates must NOT interfere once the in-scope competitor is cleared.
  for (const different of [
    [alternate.owner, scope.customerId, scope.solutionId, ontology],
    [owner.owner, 'other-customer', scope.solutionId, ontology],
    [owner.owner, scope.customerId, 'other-solution', ontology],
    [owner.owner, scope.customerId, scope.solutionId, 'OtherOntology'],
  ]) {
    await db.query(`INSERT INTO ${db.schema}.solution_installations
      (id,owner,customer_id,solution_id,ontology,solution_version,package_digest,overlay_digest,
       solution_config_digest,ontology_release,bundle_digest,state,details,installed_by)
      SELECT $2,$3,$4,$5,$6,solution_version,package_digest,overlay_digest,$7,
             ontology_release,bundle_digest,state,details,installed_by FROM ${db.schema}.solution_installations WHERE id=$1`,
    [competingReceipt.installation.id, randomUUID(), ...different, digest(different)]);
  }
  // Still rejected while the in-scope competing row is upgrade_prepared.
  const withOutOfScopeRows = await publicationState();
  await assert.rejects(recovery.service('supersede_prepared_solution_upgrade', validSupersedeR3), recoveryConflict);
  assert.deepEqual(await publicationState(), withOutOfScopeRows);
  assert.equal(afterCompetingState.length, 6);

  // Clear the in-scope competing row (leaving the 4 out-of-scope rows intact).
  await db.query(`UPDATE ${db.schema}.solution_installations SET state='superseded' WHERE id=$1`, [competingReceipt.installation.id]);
  // Calling supersede_prepared_solution_upgrade on a row that was manually set to state='superseded' without details.supersededPrepared -> 409!
  const beforeManualSupersededReject = await publicationState();
  await assert.rejects(recovery.service('supersede_prepared_solution_upgrade', {
    installationId: competingReceipt.installation.id,
    release: competingReceipt.preparedModel.release,
    bundleDigest: competingReceipt.bundle.bundleDigest,
    expectedEvaluationPlanDigest: guardR3.evaluationPlanDigest,
    reason: 'Should fail because superseded without governed supersededPrepared metadata',
  }), recoveryConflict);
  assert.deepEqual(await publicationState(), beforeManualSupersededReject);

  // 3. Governed supersede of preparedR3 -> succeeds atomically and preserves full audit trail.
  const supersededR3 = await recovery.service<SupersedeReceipt>('supersede_prepared_solution_upgrade', validSupersedeR3);
  assert.equal(supersededR3.superseded, true);
  assert.equal(supersededR3.idempotent, false);
  assert.equal(supersededR3.installationId, preparedR3.installation.id);
  assert.equal(supersededR3.release, preparedR3.preparedRelease);
  assert.equal(supersededR3.bundleDigest, preparedR3.bundleDigest);
  assert.equal(supersededR3.expectedEvaluationPlanDigest, guardR3.evaluationPlanDigest);
  assert.equal(supersededR3.supersededPrepared.reason, validSupersedeR3.reason);
  assert.equal(supersededR3.supersededPrepared.approvedBy, 'dumdum');
  assert.equal(supersededR3.supersededPrepared.actor, owner.owner);
  assert.equal(supersededR3.supersededPrepared.expectedEvaluationPlanDigest, guardR3.evaluationPlanDigest);
  assert.equal(supersededR3.supersededPrepared.previousState, 'upgrade_prepared');
  assert.ok(!Number.isNaN(Date.parse(supersededR3.supersededPrepared.supersededAt)));
  assert.equal(supersededR3.installation.id, preparedR3.installation.id);
  assert.equal(supersededR3.installation.state, 'superseded');
  assert.equal(supersededR3.installation.ontologyRelease, preparedR3.preparedRelease);
  assert.equal(supersededR3.installation.bundleDigest, preparedR3.bundleDigest);
  assert.deepEqual(supersededR3.installation.details.evaluationGuard, guardR3);
  assert.deepEqual(supersededR3.installation.details.supersededPrepared, supersededR3.supersededPrepared);

  // Verify releases & candidate_bundles states in DB.
  assert.equal((await reader.query(`SELECT state FROM ${reader.schema}.releases WHERE digest=$1`, [preparedR3.preparedRelease])).rows[0]?.state, 'superseded');
  assert.equal((await reader.query(`SELECT state FROM ${reader.schema}.candidate_bundles WHERE bundle_digest=$1`, [preparedR3.bundleDigest])).rows[0]?.state, 'superseded');

  // Idempotent replay returns identical receipt with idempotent=true and zero DB writes.
  const afterSupersedeR3 = await publicationState();
  const replayedR3 = await recovery.service<SupersedeReceipt>('supersede_prepared_solution_upgrade', validSupersedeR3);
  assert.equal(replayedR3.superseded, true);
  assert.equal(replayedR3.idempotent, true);
  assert.deepEqual(replayedR3.supersededPrepared, supersededR3.supersededPrepared);
  assert.deepEqual(replayedR3.installation, supersededR3.installation);
  assert.deepEqual(await publicationState(), afterSupersedeR3);

  // Attempting to activate / catchUp / prepareRollback / trial the superseded release or installation MUST fail closed!
  await assert.rejects(
    recovery.service('activate_prepared_solution_recovery', {
      installationId: preparedR3.installation.id, release: preparedR3.preparedRelease,
      bundleDigest: preparedR3.bundleDigest, evaluationEvidenceIds: [evidenceR3],
    }),
    recoveryConflict,
  );
  await assert.rejects(
    sdk.activateSolutionUpgrade({ installationId: preparedR3.installation.id, evaluationEvidenceIds: [evidenceR3] }),
    staleEvaluation,
  );
  await assert.rejects(meta.activate(preparedR3.preparedRelease, bindings, access), /Activate this Solution release|Prepare against the current live release/);
  await assert.rejects(meta.catchUp(preparedR3.preparedRelease, bindings, access), /Candidate base changed/);
  await assert.rejects(meta.prepareRollback(preparedR3.preparedRelease, bindings, access), /previously active retired release/);
  await assert.rejects(
    sdk.service('trial_candidate_scenarios', {
      release: preparedR3.preparedRelease, installationId: preparedR3.installation.id, suite: suiteR3,
    }),
    (error: unknown) => error instanceof OntologyHttpError && error.status === 409,
  );
  assert.deepEqual(await publicationState(), afterSupersedeR3);

  // 4. Native prepare_solution_upgrade on the EXACT SAME signed solution package with suite r4 now succeeds!
  const preparedR4 = await sdk.prepareSolutionUpgrade<PreparedHttp>({
    package: signedCandidatePackage, overlay, ...guardR4,
  });
  assert.equal(preparedR4.installation.state, 'upgrade_prepared');
  assert.notEqual(preparedR4.installation.id, preparedR3.installation.id);
  assert.notEqual(preparedR4.preparedRelease, preparedR3.preparedRelease);
  assert.notEqual(preparedR4.bundleDigest, preparedR3.bundleDigest);
  assert.deepEqual(preparedR4.installation.details.evaluationGuard, guardR4);
  const { evidenceId: evidenceR4 } = await sdk.service<{ evidenceId: string }>('trial_candidate_scenarios', {
    release: preparedR4.preparedRelease, installationId: preparedR4.installation.id, suite: suiteR4,
  });
  // Idempotent replay for the old superseded r3 installation still succeeds without disturbing r4!
  const replayedR3AfterR4 = await recovery.service<SupersedeReceipt>('supersede_prepared_solution_upgrade', validSupersedeR3);
  assert.equal(replayedR3AfterR4.idempotent, true);
  assert.equal((await sdk.getSolutionInstallation<{ state: string }>(preparedR4.installation.id)).state, 'upgrade_prepared');

  // 5. Mid-window drift check: advance watched object revision AGAIN (2 -> 3) after re-prepare!
  await new Objects(db, await meta.active(), access).edit(item, 2, { name: 'Retained case r3' });
  const beforeMidWindowDrift = await publicationState();
  await assert.rejects(
    recovery.service('activate_prepared_solution_recovery', {
      installationId: preparedR4.installation.id, release: preparedR4.preparedRelease,
      bundleDigest: preparedR4.bundleDigest, evaluationEvidenceIds: [evidenceR4],
    }),
    staleEvaluation,
  );
  await assert.rejects(
    sdk.activateSolutionUpgrade({ installationId: preparedR4.installation.id, evaluationEvidenceIds: [evidenceR4] }),
    staleEvaluation,
  );
  assert.deepEqual(await publicationState(), beforeMidWindowDrift);

  // Supersede r4 (omitting optional approvedBy -> approvedBy: null), save suite r5 (object revision 3), re-prepare & activate once!
  const supersededR4 = await recovery.service<SupersedeReceipt>('supersede_prepared_solution_upgrade', {
    installationId: preparedR4.installation.id,
    release: preparedR4.preparedRelease,
    bundleDigest: preparedR4.bundleDigest,
    expectedEvaluationPlanDigest: guardR4.evaluationPlanDigest,
    reason: 'Mid-window drift invalidated r4; superseding for clean r5 window',
  });
  assert.equal(supersededR4.superseded, true);
  assert.equal(supersededR4.idempotent, false);
  assert.equal(supersededR4.supersededPrepared.approvedBy, null);

  const trialR5 = buildTrial(3, 'CaseRev3');
  const suiteR5 = await sdk.service<{ id: string; revision: number }>('save_evaluation_suite', {
    id: suiteR4.id, revision: suiteR4.revision, requestId: suiteReqId, name: 'MDN_SEO_GEO_Evaluation_Suite', trial: trialR5,
  });
  assert.equal(suiteR5.revision, 5);
  const guardR5 = {
    evaluationPlanDigest: digest('approved plan r5'),
    evaluationPolicyDigest: policyDigest,
    evaluationSuites: [{ ...suiteR5, trialDigest: digest(trialR5) }],
  };
  const preparedR5 = await sdk.prepareSolutionUpgrade<PreparedHttp>({
    package: signedCandidatePackage, overlay, ...guardR5,
  });
  assert.notEqual(preparedR5.preparedRelease, preparedR4.preparedRelease);
  const { evidenceId: evidenceR5 } = await sdk.service<{ evidenceId: string }>('trial_candidate_scenarios', {
    release: preparedR5.preparedRelease, installationId: preparedR5.installation.id, suite: suiteR5,
  });
  const activated = await recovery.service<Activation>('activate_prepared_solution_recovery', {
    installationId: preparedR5.installation.id, release: preparedR5.preparedRelease,
    bundleDigest: preparedR5.bundleDigest, evaluationEvidenceIds: [evidenceR5],
  });
  assert.equal(activated.installation.id, preparedR5.installation.id);
  assert.equal(activated.installation.state, 'installed');
  assert.equal(activated.ontologyRelease, preparedR5.preparedRelease);
  assert.equal((await observed.active()).release, preparedR5.preparedRelease);
  assert.equal((await observed.active()).runtimeId, runtimeId);

  // Cannot supersede the now-live installed release (409 + zero writes).
  const afterActivationState = await publicationState();
  await assert.rejects(recovery.service('supersede_prepared_solution_upgrade', {
    installationId: preparedR5.installation.id,
    release: preparedR5.preparedRelease,
    bundleDigest: preparedR5.bundleDigest,
    expectedEvaluationPlanDigest: guardR5.evaluationPlanDigest,
    reason: 'Must never supersede live installed release',
  }), recoveryConflict);
  assert.deepEqual(await publicationState(), afterActivationState);

  // Real prepared rollback installation MUST also be rejected fail-closed with 409 + zero writes.
  const preparedRollback = await sdk.prepareSolutionRollback<PreparedHttp>({
    installationId: preparedR5.installation.id,
    expectedRelease: preparedR5.preparedRelease,
    expectedBundleDigest: preparedR5.bundleDigest,
    targetRelease: original.model.release,
    expectedRuntimeId: original.model.runtimeId,
    ...guardR5,
  });
  assert.equal(preparedRollback.installation.state, 'upgrade_prepared');
  assert.ok(preparedRollback.installation.details.rollback);
  const afterRollbackPrepare = await publicationState();
  await assert.rejects(recovery.service('supersede_prepared_solution_upgrade', {
    installationId: preparedRollback.installation.id,
    release: preparedRollback.preparedRelease,
    bundleDigest: preparedRollback.bundleDigest,
    expectedEvaluationPlanDigest: guardR5.evaluationPlanDigest,
    reason: 'Must never supersede a prepared rollback installation',
  }), recoveryConflict);
  assert.deepEqual(await publicationState(), afterRollbackPrepare);

  // Verify audit preservation, business data, rules, and signed 0.8.3 artifact integrity.
  const storedR3 = await sdk.getSolutionInstallation<PreparedHttp['installation']>(preparedR3.installation.id);
  const storedR4 = await sdk.getSolutionInstallation<PreparedHttp['installation']>(preparedR4.installation.id);
  const storedOriginal = await sdk.getSolutionInstallation<PreparedHttp['installation']>(original.installation.id);
  assert.equal(storedR3.state, 'superseded');
  assert.deepEqual(storedR3.details.evaluationGuard, guardR3);
  assert.equal(storedR3.details.supersededPrepared?.approvedBy, 'dumdum');
  assert.equal(storedR4.state, 'superseded');
  assert.deepEqual(storedR4.details.evaluationGuard, guardR4);
  assert.equal(storedR4.details.supersededPrepared?.approvedBy, null);
  assert.equal(storedOriginal.state, 'superseded');
  assert.equal(storedOriginal.details.supersededPrepared, undefined);
  assert.equal((await new Objects(reader, await observed.active(), independent).read(item)).properties.name, 'Retained case r3');
  assert.equal((await new Objects(reader, await observed.active(), independent).read(item)).revision, 3);
  assert.deepEqual(await rules(), beforeRules);
  assert.deepEqual(signedArtifact(), signed);
  assert.equal(verify(null, signedArtifact(), publisher.publicKey, signature), true);

  // Verify SQL role restoration under real PostgreSQL RLS + FOUNDRY_CATALOG_ROLE.
  const suffix = randomUUID().replaceAll('-', '').slice(0, 12);
  const catalogRole = `eigos_cat_${suffix}`;
  const tenantRole = `eigos_ten_${suffix}`;
  const priorCatalogRole = process.env.FOUNDRY_CATALOG_ROLE;
  await db.query(`CREATE ROLE "${catalogRole}" NOLOGIN BYPASSRLS`);
  await db.query(`CREATE ROLE "${tenantRole}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
  await db.query(`GRANT "${catalogRole}" TO "${tenantRole}" WITH INHERIT FALSE, SET TRUE`);
  await db.query(`GRANT USAGE ON SCHEMA ${db.schema} TO "${catalogRole}", "${tenantRole}"`);
  await db.query(`GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${db.schema} TO "${catalogRole}"`);
  await db.query(`GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${db.schema} TO "${catalogRole}"`);
  await db.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${db.schema} TO "${tenantRole}"`);
  await db.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${db.schema} TO "${tenantRole}"`);
  await db.query(`REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ${db.schema}.releases, ${db.schema}.ontology, ${db.schema}.bundle_activation_receipts FROM "${tenantRole}"`);
  await installOwnerIsolation(db);
  const tenantUrl = new URL(url.href);
  tenantUrl.username = tenantRole;
  tenantUrl.password = 'synthetic-only';
  const rlsDb = new Database(tenantUrl.href, schema, runtimeId, undefined, true);
  t.after(async () => {
    if (priorCatalogRole === undefined) delete process.env.FOUNDRY_CATALOG_ROLE;
    else process.env.FOUNDRY_CATALOG_ROLE = priorCatalogRole;
    await rlsDb.close();
    await db.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${db.schema} FROM "${catalogRole}", "${tenantRole}"`).catch(() => {});
    await db.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${db.schema} FROM "${catalogRole}", "${tenantRole}"`).catch(() => {});
    await db.query(`REVOKE USAGE ON SCHEMA ${db.schema} FROM "${catalogRole}", "${tenantRole}"`).catch(() => {});
    await db.query(`DROP ROLE IF EXISTS "${tenantRole}"`).catch(() => {});
    await db.query(`DROP ROLE IF EXISTS "${catalogRole}"`).catch(() => {});
  });
  // Clear the rollback prepared row so a fresh competing upgrade can be prepared for the RLS role-restoration test.
  await db.query(`UPDATE ${db.schema}.solution_installations SET state='superseded' WHERE id=$1`, [preparedRollback.installation.id]);
  const rlsPrepared = await native.prepareUpgrade(access, meta, bindings, access, sealed(competing), overlay, guardR5);
  const rlsRecoveryBindings = await withPreparedSolutionRecovery(installation.assemble(rlsDb), {
    engineRoot, engineCoreDigest, scope, dataConnections,
  });
  const rlsClient = (await listen(rlsRecoveryBindings, rlsDb))();
  // Without FOUNDRY_CATALOG_ROLE, RLS restricts tenantRole and supersede fails closed!
  delete process.env.FOUNDRY_CATALOG_ROLE;
  await assert.rejects(rlsClient.service('supersede_prepared_solution_upgrade', {
    installationId: rlsPrepared.installation.id,
    release: rlsPrepared.preparedModel.release,
    bundleDigest: rlsPrepared.bundle.bundleDigest,
    expectedEvaluationPlanDigest: guardR5.evaluationPlanDigest,
    reason: 'Should reject without catalog role',
  }), (error: unknown) => error instanceof OntologyHttpError && error.status === 409);

  // With FOUNDRY_CATALOG_ROLE configured, asCatalog escalates for releases and restores tenantRole before tenant updates & exit!
  process.env.FOUNDRY_CATALOG_ROLE = catalogRole;
  const rlsSuperseded = await rlsClient.service<SupersedeReceipt>('supersede_prepared_solution_upgrade', {
    installationId: rlsPrepared.installation.id,
    release: rlsPrepared.preparedModel.release,
    bundleDigest: rlsPrepared.bundle.bundleDigest,
    expectedEvaluationPlanDigest: guardR5.evaluationPlanDigest,
    reason: 'Governed supersede under strict RLS + catalog role',
    approvedBy: 'rls-auditor',
  });
  assert.equal(rlsSuperseded.superseded, true);
  assert.equal(rlsSuperseded.idempotent, false);
  assert.equal(rlsSuperseded.installation.state, 'superseded');
  assert.equal((await rlsDb.query<{ role: string }>('SELECT current_user AS role')).rows[0]?.role, tenantRole);
  assert.equal((await reader.query(`SELECT state FROM ${reader.schema}.releases WHERE digest=$1`, [rlsPrepared.preparedModel.release])).rows[0]?.state, 'superseded');
  const rlsReplayed = await rlsClient.service<SupersedeReceipt>('supersede_prepared_solution_upgrade', {
    installationId: rlsPrepared.installation.id,
    release: rlsPrepared.preparedModel.release,
    bundleDigest: rlsPrepared.bundle.bundleDigest,
    expectedEvaluationPlanDigest: guardR5.evaluationPlanDigest,
    reason: 'Governed supersede under strict RLS + catalog role',
    approvedBy: 'rls-auditor',
  });
  assert.equal(rlsReplayed.superseded, true);
  assert.equal(rlsReplayed.idempotent, true);
  assert.deepEqual(rlsReplayed.supersededPrepared, rlsSuperseded.supersededPrepared);
  assert.equal((await rlsDb.query<{ role: string }>('SELECT current_user AS role')).rows[0]?.role, tenantRole);
});
