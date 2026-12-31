import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test, type TestContext } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { PermissionDenied } from '../packages/core/identity.js';
import type { Classification } from '../packages/ontology/classification.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Governance } from '../packages/runtime/governance.js';
import { fixture, principal } from './platform-fixture.js';

const low: Classification = { sensitivity: 'INTERNAL', compartments: [] };
const high: Classification = { sensitivity: 'CONFIDENTIAL', compartments: [] };
const editor = { ...principal, clientId: 'editor' };
const limited = { ...principal, clientId: 'limited-editor' };

async function definitions(t: TestContext) {
  const { db, metadata, publisher, capabilities, model: original, close } = await fixture();
  t.after(close);
  const document = structuredClone(original.document);
  document.version = '2';
  const record = document.objectTypes[0]!;
  document.objectTypes.push({ ...structuredClone(record), apiName: 'OpenRecord' });
  record.properties.name!.classification = high;
  record.properties.name!.description = 'Classified property description';
  const model = await metadata.publish(document, capabilities, publisher);
  const ontology = model.document.id;
  await setGrants(db, principal.owner, [...businessGrants(model), { resource: ontology, permission: 'manage_definition' }]);
  const cap = async (label: Classification) => {
    await db.query(`INSERT INTO ${db.schema}.client_clearances VALUES ($1,$2)
      ON CONFLICT(client_id) DO UPDATE SET clearance=excluded.clearance`, [limited.clientId, label]);
  };
  await cap(low);
  const governance = new Governance(db, metadata, capabilities);
  const author = await Access.load(db, editor);
  const alternate = structuredClone(document);
  alternate.version = '3';
  delete alternate.objectTypes[0]!.properties.name!.classification;
  alternate.objectTypes[0]!.properties.name!.description = 'Replacement description';
  const branch = await governance.create(author, { ontology, name: 'Original' });
  const revision = await governance.create(author, { ontology, name: 'Proposed change', body: alternate });
  return { db, model, ontology, capabilities, branch, revision, governance, cap };
}

for (const transport of ['HTTP', 'MCP'] as const) {
  test(transport + ' refuses a complete definition above the client cap, including the base of a proposal', async t => {
    const { db, ontology, capabilities, branch, revision, cap } = await definitions(t);
    const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: 'fixture-token-'.repeat(3) });
    const host = createHostApp(config, db, { ...capabilities, projectTaskResult: value => value }, ontology,
      async token => token === limited.clientId ? limited : editor);
    const server = host.app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => new Promise<void>(done => server.close(() => done())));
    const url = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
    const call = async (clientId: string, name: string, args: unknown) => {
      const mcp = transport === 'MCP';
      const response = await fetch(url + (mcp ? '/mcp/admin' : '/ontology/services/' + name), {
        method: 'POST', headers: { authorization: 'Bearer ' + clientId, 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
        body: JSON.stringify(mcp ? { jsonrpc: '2.0', id: randomUUID(), method: 'tools/call', params: { name: 'ontology_' + name, arguments: args } } : args),
      });
      const wire = await response.text();
      if (!mcp) return { status: response.status, text: wire };
      assert.equal(response.status, 200);
      const envelope = response.headers.get('content-type')?.includes('text/event-stream')
        ? wire.split('\n').filter(line => line.startsWith('data:')).at(-1)?.slice(5) : wire;
      const { result } = JSON.parse(envelope!);
      assert.ok(result, name + ' returned no tool result');
      const text = JSON.stringify(result.content);
      if (result.isError) assert.match(text, /Client clearance/i);
      return { status: result.isError ? 403 : 200, text };
    };
    const operations = {
      raw_definition: {}, get_branch: { id: branch.id }, proposal_diff: { id: revision.id },
      export_package: { ontology, resources: [{ kind: 'object', name: 'TestRecord' }] },
    };
    const failures: string[] = [];
    for (const [name, args] of Object.entries(operations)) {
      const full = await call(editor.clientId, name, args);
      assert.equal(full.status, 200, name + ' ' + full.text.slice(0, 160));
      assert.match(full.text, /Classified property description/, name);
      const denied = await call(limited.clientId, name, args);
      if (denied.status !== 403 || denied.text.includes('Classified property description')) failures.push(name);
    }
    const allowed = await call(limited.clientId, 'export_package', { ontology, resources: [{ kind: 'object', name: 'OpenRecord' }] });
    assert.equal(allowed.status, 200);
    assert.match(allowed.text, /OpenRecord/);
    assert.doesNotMatch(allowed.text, /Classified property description/);
    await cap(high);
    for (const [name, args] of Object.entries(operations)) {
      const full = await call(limited.clientId, name, args);
      assert.equal(full.status, 200, name);
      assert.match(full.text, /Classified property description/, name);
    }
    assert.deepEqual(failures, []);
  });
}

test('a refused branch creation leaves no partial branch or filtered body', async t => {
  const { db, governance, ontology } = await definitions(t);
  const author = await Access.load(db, limited);
  await assert.rejects(governance.create(author, { ontology, name: 'Denied' }), PermissionDenied);
  assert.equal((await db.query(`SELECT 1 FROM ${db.schema}.ontology_branches WHERE name='Denied'`)).rowCount, 0);
});
