import assert from 'node:assert/strict';
import { dirname, join } from 'node:path';
import { Access } from '../../../packages/runtime/access.js';
import { Database } from '../../../packages/runtime/database.js';
import { PublishedOntology } from '../../../packages/runtime/published-ontology.js';
import { BallistaStagedAdapter } from '../../../packages/runtime/query-execution/ballista-staged.js';
import { LocalInputSnapshotCatalog } from '../../../packages/runtime/query-execution/input-snapshot-catalog.js';
import { InputSnapshotParquetCodec } from '../../../packages/runtime/query-execution/input-snapshot-parquet.js';
import { QueryResultService } from '../../../packages/runtime/query-execution/result-service.js';
import { fixtureTransport } from './transport.js';

const { EIGOS_TEST_DATABASE_URL: connection, EIGOS_INPUT_SNAPSHOT_BIN: codecPath,
  FOUNDRY_BALLISTA_FIXTURE: fixture, FOUNDRY_BALLISTA_INPUTS: inputRoot,
  FOUNDRY_FIXTURE_SCHEMA: schema, FOUNDRY_FIXTURE_TENANT: tenantId, FOUNDRY_FIXTURE_KEY: key } = process.env;
assert.ok(connection && codecPath && fixture && inputRoot && schema && tenantId && key);
const endpoint = new URL(connection);
assert.equal(endpoint.hostname, '127.0.0.1');
assert.equal(endpoint.password, 'synthetic-only');
assert.match(fixture, /^foundry-p5-[a-z0-9]+$/);
const [mode, jobId] = process.argv.slice(2);
assert.ok(jobId && (mode === 'submit' || mode === 'observe'));
const db = new Database(connection, schema);
try {
  const { rows: [row] } = await db.query(`
    SELECT r.*, pg_backend_pid() AS backend FROM ${db.schema}.releases r
    JOIN ${db.schema}.ontology o ON o.release=r.digest WHERE r.state='active'
  `);
  assert.ok(row);
  const model = new PublishedOntology(row.body, row.digest, row.projection, row.runtime_id, row.bindings);
  const access = await Access.load(db, { owner: 'user:fixture-owner', clientId: 'fixture-client', scopes: ['ontology:read'] },
    undefined, [model.document.id]);
  const context = { access, model };
  const installation = { tenantId, installationId: 'isolated-p5' };
  const root = dirname(inputRoot);
  const results = new QueryResultService(db, installation, join(root, 'results'), Buffer.from(key, 'hex'));
  const { transport } = fixtureTransport(fixture, inputRoot, message => process.stderr.write(message + '\n'));
  if (mode === 'observe') {
    transport.submitOrderFilter = async () => { throw new Error('A restarted observer must never submit'); };
  }
  const adapter = new BallistaStagedAdapter(db, installation, new LocalInputSnapshotCatalog(join(root, 'catalog')),
    new InputSnapshotParquetCodec(codecPath), results, transport, fixture);
  const processIdentity = { pid: process.pid, backend: row.backend };
  if (mode === 'submit') {
    const receipt = await adapter.start(context, { jobId, requestId: 'approved-orders', plan: 'order-ids-with-at-least-three-units-v1' },
      AbortSignal.timeout(20_000));
    console.log(JSON.stringify({ ...processIdentity, receipt }));
  } else {
    const dispatch = await adapter.getDispatch(context, jobId);
    const observation = await adapter.observe(context, jobId);
    console.log(JSON.stringify({ ...processIdentity, upstreamId: dispatch.upstreamId, fenceId: dispatch.fence.id, observation }));
  }
} finally {
  await db.close();
}
