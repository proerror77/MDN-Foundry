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
    { Database }, { Metadata }, { Ontology }, { loadInstallation }, { SolutionInstaller, packageSolution },
    { trialScenariosSchema }, { Access, businessGrants, setGrants }, { Objects }, { digest },
    { createHostApp }, { readConfig },
  ] = await Promise.all([
    load<typeof import('../../packages/runtime/database.js')>('packages/runtime/database.js'),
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
  await db.initialize();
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
  assert.deepEqual(capability, { contract: 'prepared-solution-recovery-v1', ...scope, actor: owner.owner, runtimeId,
    release: original.model.release, engineCoreDigest });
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
