import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test, type TestContext } from 'node:test';
import express from 'express';
import { mountWorkbenchAiFdeProxy } from '../apps/gateway/workbench-aifde-proxy.js';

async function listen(t: TestContext, server: Server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(done => server.close(() => done())));
  return 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
}

for (const token of ['synthetic-operator', undefined]) {
  test('session ownership follows the persisted subject across restarts, operator=' + Boolean(token), async t => {
    const calls: { path: string; subject?: string | string[]; creator: string | null }[] = [];
    let creator: string | null = 'person-1';
    const baseUrl = await listen(t, createServer(async (req, res) => {
      const url = new URL(req.url!, 'http://127.0.0.1');
      calls.push({ path: url.pathname, subject: req.headers['x-mdn-agents-subject'], creator: url.searchParams.get('created_by') });
      req.resume();
      res.setHeader('content-type', 'application/json');
      const session = { id: 'fixture', created_by: creator, metadata: { created_by: 'person-1' } };
      if (url.pathname === '/api/sessions' && req.method === 'GET') {
        return res.end(JSON.stringify([session, { id: 'other', created_by: 'person-2' }, { id: 'legacy', owner: 'person-1' }]));
      }
      res.end(JSON.stringify(session));
    }));
    const start = async (subject?: string) => {
      const app = express();
      app.use(express.json());
      mountWorkbenchAiFdeProxy(app, () => ({ owner: 'owner-digest', subject, scopes: ['ontology:read', 'ontology:write'] }),
        { baseUrl, token, env: {}, outboxReconcileIntervalMs: 0 });
      const url = await listen(t, createServer(app));
      return (path: string, post = false) => fetch(url + '/workbench/aifde/' + path, {
        method: post ? 'POST' : 'GET', headers: { authorization: 'Bearer synthetic', 'x-mdn-agents-subject': 'untrusted',
          'content-type': 'application/json' },
        ...(post && { body: JSON.stringify(path.startsWith('evolve/') ? {} : { message: 'hello', created_by: 'untrusted' }) }),
      });
    };
    const first = await start('person-1');
    assert.equal((await first('sessions', true)).status, 200);
    assert.equal(calls[0]?.subject, 'person-1');
    const next = await start('person-1');
    const list = await next('sessions?created_by=untrusted');
    assert.equal(calls.at(-1)?.creator, 'person-1');
    assert.deepEqual((await list.json() as { id: string }[]).map(item => item.id), ['fixture']);
    for (const route of ['sessions/fixture', 'sessions/fixture/events', 'sessions/fixture/messages']) {
      assert.equal((await next(route, route.endsWith('messages'))).status, 200);
    }
    assert.ok(calls.every(call => call.subject === 'person-1'));
    for (creator of ['person-2', null]) {
      for (const route of ['sessions/fixture', 'sessions/fixture/events', 'sessions/fixture/messages']) {
        assert.equal((await first(route, route.endsWith('messages'))).status, 403);
        assert.equal(calls.at(-1)?.path, '/api/sessions/fixture');
      }
    }
    const noSubject = await start();
    const before = calls.length;
    assert.equal((await noSubject('sessions')).status, 401);
    assert.equal((await noSubject('sessions', true)).status, 401);
    assert.equal((await noSubject('sessions/fixture/events')).status, 401);
    assert.equal(calls.length, before);
    assert.equal((await noSubject('evolve/runs/preview-brief', true)).status, 200);
    assert.equal(calls.at(-1)?.subject, 'owner-digest');
  });
}
