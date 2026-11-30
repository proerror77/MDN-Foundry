import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { test } from 'node:test';
import express from 'express';
import { mountOntologyWorkbench } from '../apps/gateway/ontology-workbench.js';
import { readConfig } from '../packages/core/config.js';

test('Ontology Workbench serves 0.9/0.10 Organizations, D1 Pipelines, and D2 Governance & Bundles modules and mounts navigation controls', async t => {
  const app = express();
  const config = readConfig({
    DATABASE_URL: 'postgresql://postgres:postgres@127.0.0.1:5432/postgres',
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'dev-workbench-token-'.repeat(2),
  });
  mountOntologyWorkbench(
    app,
    config,
    async () => ({ owner: 'user:wb', scopes: ['ontology:read', 'ontology:write'] }),
    'WorkbenchOps',
  );
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const htmlRes = await fetch(`${baseUrl}/workbench/`);
  assert.equal(htmlRes.status, 200);
  const html = await htmlRes.text();
  assert.ok(html.includes('data-page="organizations"'), 'HTML must include organizations nav button');
  assert.ok(html.includes('data-page="pipelines"'), 'HTML must include pipelines nav button');
  assert.ok(html.includes('data-page="governanceBundles"'), 'HTML must include governanceBundles nav button');
  assert.ok(html.includes('id="organization-scope"'), 'HTML must include organization scope selector');

  for (const file of ['organizations.js', 'pipelines.js', 'governance-bundles.js']) {
    const res = await fetch(`${baseUrl}/workbench/${file}`);
    assert.equal(res.status, 200, `${file} must be served with 200`);
    const source = await res.text();
    assert.ok(source.includes('export async function render'), `${file} must export render function`);
    // Verify valid ES module syntax via Node dynamic import of the static file on disk
    const onDisk = join(process.cwd(), 'apps/ontology-workbench', file);
    assert.equal(source, readFileSync(onDisk, 'utf8'));
    const mod = await import(onDisk);
    assert.equal(typeof Object.values(mod)[0], 'function', `${file} must parse as a valid ES module`);
  }
});
