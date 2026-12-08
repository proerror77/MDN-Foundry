import assert from 'node:assert/strict';
import { test } from 'node:test';
import { foundryEnv, foundryHeader, normalizeFoundryEnv, readConfig } from '../packages/core/config.js';
import { configuredDataConnectionOptions } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { kernelMode } from '../packages/runtime/kernel/registry.js';
import { KernelClient } from '../packages/runtime/kernel/client.js';

test('foundryEnv resolves FOUNDRY_* > MDN_FOUNDRY_* > EIGOS_*', () => {
  assert.equal(foundryEnv('PG_SCHEMA', { EIGOS_PG_SCHEMA: 'eigos_v030' }), 'eigos_v030');
  assert.equal(
    foundryEnv('PG_SCHEMA', { EIGOS_PG_SCHEMA: 'eigos_v030', MDN_FOUNDRY_PG_SCHEMA: 'foundry_v1' }),
    'foundry_v1',
  );
  assert.equal(
    foundryEnv('PG_SCHEMA', {
      EIGOS_PG_SCHEMA: 'eigos_v030',
      MDN_FOUNDRY_PG_SCHEMA: 'foundry_v1',
      FOUNDRY_PG_SCHEMA: 'foundry_v2',
    }),
    'foundry_v2',
  );
});

test('foundryHeader resolves x-foundry-* before legacy x-eigos-*', () => {
  assert.equal(foundryHeader({ 'x-eigos-delivery-id': 'legacy-1' }, 'delivery-id'), 'legacy-1');
  assert.equal(
    foundryHeader({ 'x-eigos-delivery-id': 'legacy-1', 'x-foundry-delivery-id': 'canon-2' }, 'delivery-id'),
    'canon-2',
  );
  assert.equal(foundryHeader({ 'x-foundry-signature': 'sha256=abc' }, 'signature'), 'sha256=abc');
});

test('readConfig accepts canonical FOUNDRY_* variables without legacy EIGOS_* keys', () => {
  const cfg = readConfig({
    DATABASE_URL: 'postgres://user:pass@127.0.0.1:5432/db',
    HOST: '127.0.0.1',
    PORT: '4780',
    PUBLIC_URL: 'http://127.0.0.1:4780',
    FOUNDRY_PG_SCHEMA: 'foundry_v070',
    FOUNDRY_AUTH_MODE: 'development',
    FOUNDRY_DEV_TOKEN: 'a'.repeat(40),
    FOUNDRY_PIPELINE_SNAPSHOT_DIR: '/tmp/snaps',
    FOUNDRY_PIPELINE_INPUT_ROOTS: '/tmp/inputs',
  });
  assert.equal(cfg.EIGOS_PG_SCHEMA, 'foundry_v070');
  assert.equal(cfg.EIGOS_AUTH_MODE, 'development');
  assert.equal(cfg.EIGOS_DEV_TOKEN, 'a'.repeat(40));
  assert.equal(cfg.EIGOS_PIPELINE_SNAPSHOT_DIR, '/tmp/snaps');
  assert.equal(cfg.EIGOS_PIPELINE_INPUT_ROOTS, '/tmp/inputs');
});

test('normalizeFoundryEnv and configuredDataConnectionOptions honor FOUNDRY_* precedence', () => {
  const norm = normalizeFoundryEnv({
    EIGOS_PIPELINE_SNAPSHOT_DIR: '/old/snaps',
    FOUNDRY_PIPELINE_SNAPSHOT_DIR: '/new/snaps',
    FOUNDRY_PIPELINE_INPUT_ROOTS: '/new/inputs',
  });
  assert.equal(norm.EIGOS_PIPELINE_SNAPSHOT_DIR, '/new/snaps');
  const opts = configuredDataConnectionOptions({
    FOUNDRY_PIPELINE_SNAPSHOT_DIR: '/new/snaps',
    FOUNDRY_PIPELINE_INPUT_ROOTS: '/new/inputs',
  });
  assert.deepEqual(opts, {
    snapshotStorageRoot: '/new/snaps',
    allowedInputRoots: ['/new/inputs'],
  });
});

test('Database schema validation accepts both foundry_* and eigos_* schemas', async () => {
  const dbFoundry = new Database('postgres://postgres:synthetic-only@127.0.0.1:5432/postgres', 'foundry_v017');
  assert.equal(dbFoundry.schema, '"foundry_v017"');
  await dbFoundry.close();

  const dbEigos = new Database('postgres://postgres:synthetic-only@127.0.0.1:5432/postgres', 'eigos_v017');
  assert.equal(dbEigos.schema, '"eigos_v017"');
  await dbEigos.close();

  assert.throws(
    () => new Database('postgres://postgres:synthetic-only@127.0.0.1:5432/postgres', 'invalid_schema'),
    /Invalid schema/,
  );
});

test('kernelMode and KernelClient.connect honor FOUNDRY_* before EIGOS_*', () => {
  const savedFoundry = process.env.FOUNDRY_KERNEL;
  const savedEigos = process.env.EIGOS_KERNEL;
  const savedFoundryTok = process.env.FOUNDRY_KERNEL_AUTH_TOKEN;
  const savedEigosTok = process.env.EIGOS_KERNEL_AUTH_TOKEN;
  try {
    delete process.env.FOUNDRY_KERNEL;
    process.env.EIGOS_KERNEL = 'shadow';
    assert.equal(kernelMode(), 'shadow');
    process.env.FOUNDRY_KERNEL = 'route';
    assert.equal(kernelMode(), 'route');

    delete process.env.FOUNDRY_KERNEL_AUTH_TOKEN;
    process.env.EIGOS_KERNEL_AUTH_TOKEN = 'legacy-tok';
    assert.equal(KernelClient.connect('http://127.0.0.1:9999').authToken, 'legacy-tok');
    process.env.FOUNDRY_KERNEL_AUTH_TOKEN = 'foundry-tok';
    assert.equal(KernelClient.connect('http://127.0.0.1:9999').authToken, 'foundry-tok');
  } finally {
    if (savedFoundry === undefined) delete process.env.FOUNDRY_KERNEL; else process.env.FOUNDRY_KERNEL = savedFoundry;
    if (savedEigos === undefined) delete process.env.EIGOS_KERNEL; else process.env.EIGOS_KERNEL = savedEigos;
    if (savedFoundryTok === undefined) delete process.env.FOUNDRY_KERNEL_AUTH_TOKEN; else process.env.FOUNDRY_KERNEL_AUTH_TOKEN = savedFoundryTok;
    if (savedEigosTok === undefined) delete process.env.EIGOS_KERNEL_AUTH_TOKEN; else process.env.EIGOS_KERNEL_AUTH_TOKEN = savedEigosTok;
  }
});
