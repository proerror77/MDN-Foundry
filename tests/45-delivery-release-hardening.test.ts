import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { FALLBACK_ENGINE_VERSION } from '../packages/core/version.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { computeImplementationDigest, isRuntimeImplementationPath } from '../packages/runtime/implementation.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture, principal } from './platform-fixture.js';

const property = (required = true) => ({ description: 'Property', schema: { type: 'string' }, required });
const itemType = (extra: Record<string, ReturnType<typeof property>> = {}) => ({
  apiName: 'Item', displayName: 'Item', description: 'Item', primaryKey: 'id', titleProperty: 'name',
  properties: { id: property(), name: property(), ...extra }, interfaces: {},
});
const groupType = {
  apiName: 'Group', displayName: 'Group', description: 'Group', primaryKey: 'id', titleProperty: 'name',
  properties: { id: property(), name: property() }, interfaces: {},
};
const emptyBindings = { describe: () => ({ functions: {}, sources: {} }) };

test('engine, SDK, lockfile and standalone fallback versions agree', async () => {
  const { version } = JSON.parse(await readFile('package.json', 'utf8'));
  const sdk = JSON.parse(await readFile('packages/sdk/package.json', 'utf8'));
  const lock = JSON.parse(await readFile('package-lock.json', 'utf8'));
  assert.equal(sdk.version, version, 'SDK');
  assert.equal(lock.version, version, 'lockfile');
  assert.equal(lock.packages[''].version, version, 'locked engine');
  assert.equal(FALLBACK_ENGINE_VERSION, version, 'standalone engine');
});

test('compatibilityDigest separates contract compatibility from strict runtimeId checks', async () => {
  const f = await fixture();
  try {
    const strictMismatch = f.metadata.compatibilityDigest(f.model, f.capabilities);
    assert.equal(strictMismatch, f.metadata.compatibilityDigest(f.model));
    assert.equal(f.metadata.isContractCompatible(f.model, f.capabilities), true);

    const changedBindings = {
      describe: () => ({ ...f.model.bindings, functions: { ...f.model.bindings.functions, extraFn: 'changed-binding' } }),
    };
    assert.equal(f.metadata.isContractCompatible(f.model, changedBindings), false);
    assert.throws(() => f.metadata.checkBindings(f.model, changedBindings), /does not match this runtime implementation/);
    assert.throws(
      () => f.metadata.checkBindings(f.model, changedBindings, { allowCompatibleRuntime: true }),
      /does not match this runtime implementation/,
    );

    await f.db.query(`UPDATE ${f.schema}.releases SET runtime_id='stale-runtime-id' WHERE digest=$1`, [f.model.release]);
    const staleMetadata = new Metadata(f.db, f.model.document.id);
    const staleModel = await staleMetadata.active();
    assert.equal(staleModel.runtimeId, 'stale-runtime-id');
    assert.equal(staleMetadata.isContractCompatible(staleModel, f.capabilities), true);
    assert.throws(() => staleMetadata.checkBindings(staleModel, f.capabilities), /does not match this runtime implementation/);
    assert.doesNotThrow(() => staleMetadata.checkBindings(staleModel, f.capabilities, { allowCompatibleRuntime: true }));
  } finally {
    await f.close();
  }
});

test('ontology rollback prepares a fresh candidate projection from a retired release and activates cleanly', async () => {
  const f = await fixture();
  try {
    const v1Doc = {
      id: 'RollbackTest', version: '1.0.0', objectTypes: [itemType()],
      interfaceTypes: [], linkTypes: [], functionTypes: [], actionTypes: [], dataSources: [],
    };
    const v2Doc = {
      ...v1Doc, version: '2.0.0', objectTypes: [itemType({ note: property(false) })],
    };
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'RollbackTest', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();

    const v1 = await f.metadata.publish(v1Doc, emptyBindings, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(v1));
    const accessV1 = await Access.load(f.db, principal);
    await new Objects(f.db, v1, accessV1).create({ type: 'Item', id: 'item-1' }, { id: 'item-1', name: 'First' });

    const v2 = await f.metadata.publish(v2Doc, emptyBindings, f.publisher);
    const accessV2 = await Access.load(f.db, principal);
    await new Objects(f.db, v2, accessV2).create({ type: 'Item', id: 'item-2' }, { id: 'item-2', name: 'Second', note: 'v2-only' });

    await assert.rejects(() => f.metadata.rollback(v2.release, emptyBindings, f.publisher), /already active/);
    const preparedOnly = await f.metadata.prepare(v2Doc, emptyBindings, f.publisher);
    await assert.rejects(() => f.metadata.rollback(preparedOnly.release, emptyBindings, f.publisher), /previously active retired release/);
    await assert.rejects(() => f.metadata.rollback('0'.repeat(64), emptyBindings, f.publisher), /unavailable/);

    const rolled = await f.metadata.rollback(v1.release, emptyBindings, f.publisher);
    assert.notEqual(rolled.release, v1.release, 'Rollback must create a fresh immutable release');
    assert.notEqual(rolled.release, v2.release);
    assert.notEqual(rolled.projection, v1.projection);
    assert.notEqual(rolled.projection, v2.projection);
    assert.equal(rolled.digest, v1.digest, 'Rolled-back release definition must match v1');

    const states = (await f.db.query<{ digest: string; state: string }>(
      `SELECT digest, state FROM ${f.schema}.releases WHERE digest = ANY($1::text[])`,
      [[v1.release, v2.release, rolled.release]],
    )).rows;
    const stateByDigest = Object.fromEntries(states.map(r => [r.digest, r.state]));
    assert.equal(stateByDigest[v1.release], 'retired');
    assert.equal(stateByDigest[v2.release], 'retired');
    assert.equal(stateByDigest[rolled.release], 'active');

    const accessRolled = await Access.load(f.db, principal);
    const graphRolled = new Objects(f.db, rolled, accessRolled);
    const first = await graphRolled.read({ type: 'Item', id: 'item-1' });
    const second = await graphRolled.read({ type: 'Item', id: 'item-2' });
    assert.equal(first.properties.name, 'First');
    assert.equal(second.properties.name, 'Second');
    assert.equal(Object.hasOwn(second.properties, 'note'), false);
  } finally {
    await f.close();
  }
});

test('implementationDigest stays stable across pure UI/workbench asset edits and changes on runtime edits', async () => {
  assert.equal(isRuntimeImplementationPath('apps/workbench/index.html'), false);
  assert.equal(isRuntimeImplementationPath('apps/workbench/app.js'), false);
  assert.equal(isRuntimeImplementationPath('apps/workbench/workbench.css'), false);
  assert.equal(isRuntimeImplementationPath('apps/gateway/style.css'), false);
  assert.equal(isRuntimeImplementationPath('apps/gateway/page.html'), false);
  assert.equal(isRuntimeImplementationPath('apps/gateway/main.ts'), true);
  assert.equal(isRuntimeImplementationPath('packages/runtime/metadata.ts'), true);

  const dir = await mkdtemp(join(tmpdir(), 'foundry-impl-digest-'));
  try {
    await mkdir(join(dir, 'apps/gateway'), { recursive: true });
    await mkdir(join(dir, 'apps/workbench'), { recursive: true });
    await mkdir(join(dir, 'packages/runtime'), { recursive: true });
    await writeFile(join(dir, 'package.json'), '{"name":"foundry"}\n');
    await writeFile(join(dir, 'package-lock.json'), '{"lockfileVersion":3}\n');
    await writeFile(join(dir, 'tsconfig.json'), '{}\n');
    await writeFile(join(dir, 'apps/gateway/main.ts'), 'export const port = 3000;\n');
    await writeFile(join(dir, 'packages/runtime/core.ts'), 'export const v = 1;\n');
    await writeFile(join(dir, 'apps/workbench/index.html'), '<html><body>v1</body></html>\n');
    await writeFile(join(dir, 'apps/workbench/workbench.css'), 'body { color: black; }\n');
    await writeFile(join(dir, 'apps/workbench/app.js'), 'console.log("ui-v1");\n');
    await writeFile(join(dir, 'apps/gateway/theme.css'), '.a { color: red; }\n');
    await writeFile(join(dir, 'apps/gateway/landing.html'), '<h1>v1</h1>\n');

    const baseline = computeImplementationDigest(dir);

    await writeFile(join(dir, 'apps/workbench/index.html'), '<html><body>v2 redesigned</body></html>\n');
    await writeFile(join(dir, 'apps/workbench/workbench.css'), 'body { color: navy; font-size: 16px; }\n');
    await writeFile(join(dir, 'apps/workbench/app.js'), 'console.log("ui-v2-completely-different");\n');
    await writeFile(join(dir, 'apps/workbench/new-widget.ts'), 'export const widget = true;\n');
    await writeFile(join(dir, 'apps/gateway/theme.css'), '.a { color: blue; }\n');
    await writeFile(join(dir, 'apps/gateway/landing.html'), '<h1>v2</h1>\n');

    assert.equal(computeImplementationDigest(dir), baseline, 'UI/static asset edits must not invalidate implementationDigest');

    await writeFile(join(dir, 'packages/runtime/core.ts'), 'export const v = 2;\n');
    assert.notEqual(computeImplementationDigest(dir), baseline, 'Runtime code edits must change implementationDigest');
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('paginated projection fingerprinting produces identical digests across page sizes and detects mutations', async () => {
  const f = await fixture();
  try {
    const doc = {
      id: 'FingerprintTest', version: '1.0.0', objectTypes: [itemType(), groupType],
      interfaceTypes: [],
      linkTypes: [{
        apiName: 'Membership', description: 'Group membership',
        from: { type: 'Item', name: 'group', cardinality: 'one' },
        to: { type: 'Group', name: 'items', cardinality: 'many' },
      }],
      functionTypes: [], actionTypes: [], dataSources: [],
    };
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'FingerprintTest', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const published = await f.metadata.publish(doc, emptyBindings, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(published));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, published, access);

    for (let i = 0; i < 3; i++) {
      await graph.create({ type: 'Group', id: `g-${i}` }, { id: `g-${i}`, name: `Group ${i}` });
    }
    for (let i = 0; i < 11; i++) {
      const id = `item-${String(i).padStart(2, '0')}`;
      await graph.create({ type: 'Item', id }, { id, name: `Item ${i}` });
      await graph.link({ type: 'Membership', from: { type: 'Item', id }, to: { type: 'Group', id: `g-${i % 3}` } });
    }
    await f.db.query(
      `INSERT INTO ${f.schema}.edit_policies(ontology,type,policy) VALUES($1,'Item','user_wins')`,
      ['FingerprintTest'],
    );

    const fp1 = await f.metadata.fingerprint(published.projection, f.db.pool, 'FingerprintTest', 1);
    const fp3 = await f.metadata.fingerprint(published.projection, f.db.pool, 'FingerprintTest', 3);
    const fp5 = await f.metadata.fingerprint(published.projection, f.db.pool, 'FingerprintTest', 5);
    const fp1000 = await f.metadata.fingerprint(published.projection, f.db.pool, 'FingerprintTest', 1000);
    assert.equal(fp1, fp3);
    assert.equal(fp3, fp5);
    assert.equal(fp5, fp1000);

    const fpNoOnt1 = await f.metadata.fingerprint(published.projection, f.db.pool, undefined, 2);
    const fpNoOnt1000 = await f.metadata.fingerprint(published.projection, f.db.pool, undefined, 1000);
    assert.equal(fpNoOnt1, fpNoOnt1000);
    assert.notEqual(fpNoOnt1, fp1000);

    await graph.edit({ type: 'Item', id: 'item-07' }, 1, { name: 'Item 7 Updated' });
    const afterEdit2 = await f.metadata.fingerprint(published.projection, f.db.pool, 'FingerprintTest', 2);
    const afterEdit1000 = await f.metadata.fingerprint(published.projection, f.db.pool, 'FingerprintTest', 1000);
    assert.equal(afterEdit2, afterEdit1000);
    assert.notEqual(afterEdit2, fp1000);

    await f.db.query(
      `UPDATE ${f.schema}.edit_policies SET policy='latest_value' WHERE ontology=$1 AND type='Item'`,
      ['FingerprintTest'],
    );
    const afterPolicy = await f.metadata.fingerprint(published.projection, f.db.pool, 'FingerprintTest', 2);
    assert.notEqual(afterPolicy, afterEdit2);
  } finally {
    await f.close();
  }
});
