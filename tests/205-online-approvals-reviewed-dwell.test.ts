import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Conflict, digest } from '../packages/core/identity.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { PublishedOntology } from '../packages/runtime/published-ontology.js';
import type { ReviewedDwellContinuity } from '../packages/runtime/reviewed-dwell.js';

function buildDwellOntology(version: string): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'OnlineApprovalsDwell205',
    version,
    interfaceTypes: [],
    objectTypes: [
      {
        apiName: 'OutreachThread',
        displayName: 'Outreach Thread',
        description: 'Outreach thread',
        primaryKey: 'id',
        titleProperty: 'id',
        properties: {
          id: { description: 'Thread ID', schema: { type: 'string' }, required: true },
          replyState: { description: 'Reply state', schema: { type: 'string', enum: ['sent', 'awaiting_reply'] }, required: true },
        },
        interfaces: {},
      },
    ],
    linkTypes: [],
    actionTypes: [
      {
        apiName: 'CheckOutreachSilence',
        description: 'Check outreach thread silence',
        parameters: {},
        objectParameters: { thread: 'OutreachThread' },
        submissionCriteria: [],
        function: 'CheckOutreachSilence',
      },
    ],
    functionTypes: [
      {
        apiName: 'CheckOutreachSilence',
        description: 'Check outreach silence handler',
        parameters: {
          type: 'object',
          properties: { thread: { type: 'object' } },
          required: ['thread'],
          additionalProperties: false,
        },
        returns: { type: 'object' },
        edits: true,
      },
      {
        apiName: 'GetExecutiveOverview',
        description: 'Executive overview handler',
        parameters: { type: 'object', properties: {}, additionalProperties: false },
        returns: { type: 'object' },
      },
    ],
    dataSources: [],
  };
  addProcessLogs(doc, [{ type: 'OutreachThread', property: 'replyState' }]);
  return doc;
}

test('205.1: advanceOnlineQueue allows waiting-approval runs across JS binding & runtimeId upgrades when allowLiveApprovals=true and blocks unreviewed pending runs', async () => {
  const docV1 = buildDwellOntology('0.10.8');
  const docV2 = buildDwellOntology('0.10.9');
  const rel1 = '1'.repeat(64);
  const rel2 = '2'.repeat(64);
  const proj = 'p'.repeat(64);
  const live = new PublishedOntology(docV1, rel1, proj, 'a'.repeat(64), {
    functions: {
      CheckOutreachSilence: digest('check-silence-v1'),
      GetExecutiveOverview: digest('exec-overview-v1'),
    },
    sources: {},
  });
  const next = new PublishedOntology(docV2, rel2, proj, 'b'.repeat(64), {
    functions: {
      CheckOutreachSilence: digest('check-silence-v1'),
      GetExecutiveOverview: digest('exec-overview-v2-changed'),
    },
    sources: {},
  });

  const waitingId = randomUUID();
  const pendingDwellId = randomUUID();
  let lockedRows: Array<Record<string, unknown>> = [];

  const fakeDb = {
    schema: 'eigos_test_205',
    async query(sql: string) {
      if (sql.includes('row_security_active')) return { rows: [{ restricted: false }], rowCount: 1 };
      if (sql.includes('FROM eigos_test_205.workflow_runs')) {
        return { rows: lockedRows, rowCount: lockedRows.length };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    },
  };

  const meta = new Metadata(fakeDb as any, docV1.id) as unknown as {
    advanceOnlineQueue: (
      db: unknown,
      client: unknown,
      liveModel: PublishedOntology,
      nextModel: PublishedOntology,
      allowLiveApprovals?: boolean,
      alreadyAdvancedIds?: readonly string[],
    ) => Promise<void>;
  };

  // Case A: Only waiting-approval rows exist while GetExecutiveOverview JS binding + runtimeId changed
  lockedRows = [
    {
      id: waitingId,
      request_id: 'rule:waiting-1',
      release: rel1,
      body: { name: 'ApprovalWf', steps: [] },
      target: 'OutreachThread',
      trigger: null,
      untouched: false,
      awaitingReview: true,
    },
  ];
  await assert.rejects(
    meta.advanceOnlineQueue(fakeDb, {}, live, next, false, []),
    Conflict,
  );
  // Even on a same-definition engine-switch where waiting-approval sits on a retired ancestor release,
  // allowLiveApprovals=false MUST still reject when bindings change (incremental-projection.test.ts parity).
  const nextSameDefChangedBindings = new PublishedOntology(docV1, rel2, proj, 'b'.repeat(64), next.bindings);
  lockedRows = [
    {
      ...lockedRows[0],
      release: '0'.repeat(64), // retired ancestor release
    },
  ];
  await assert.rejects(
    meta.advanceOnlineQueue(fakeDb, {}, live, nextSameDefChangedBindings, false, []),
    Conflict,
  );
  lockedRows = [
    {
      ...lockedRows[0],
      release: rel1,
    },
  ];
  await meta.advanceOnlineQueue(fakeDb, {}, live, next, true, []);

  // Case B: Both waiting-approval AND an unreviewed pending run exist when bindings changed -> fails closed if not in alreadyAdvancedIds
  lockedRows = [
    ...lockedRows,
    {
      id: pendingDwellId,
      request_id: 'process-rule:dwell-1',
      release: rel1,
      body: { name: 'DwellRule', revision: 0, steps: [{ name: 'Action', action: 'CheckOutreachSilence', input: { thread: { object: true } } }] },
      target: 'OutreachThread',
      trigger: null,
      untouched: true,
      awaitingReview: false,
    },
  ];
  await assert.rejects(
    meta.advanceOnlineQueue(fakeDb, {}, live, next, true, []),
    Conflict,
  );

  // Case C: Once advanceReviewedDwellQueue has verified & advanced pendingDwellId in the same transaction, advanceOnlineQueue succeeds
  await meta.advanceOnlineQueue(fakeDb, {}, live, next, true, [pendingDwellId]);
});

test('205.2: advanceReviewedDwellQueue verifies untouched OutreachThread dwell runs while unrelated GetExecutiveOverview binding changes', async () => {
  const { advanceReviewedDwellQueue } = await import('../packages/runtime/reviewed-dwell.js');
  const docV1 = buildDwellOntology('0.10.8');
  const docV2 = buildDwellOntology('0.10.9');
  const rel1 = '1'.repeat(64);
  const rel2 = '2'.repeat(64);
  const proj = 'p'.repeat(64);
  const live = new PublishedOntology(docV1, rel1, proj, 'a'.repeat(64), {
    functions: {
      CheckOutreachSilence: digest('check-silence-v1'),
      GetExecutiveOverview: digest('exec-overview-v1'),
    },
    sources: {},
  });
  const next = new PublishedOntology(docV2, rel2, proj, 'b'.repeat(64), {
    functions: {
      CheckOutreachSilence: digest('check-silence-v1'),
      GetExecutiveOverview: digest('exec-overview-v2-changed'),
    },
    sources: {},
  });

  const runId = randomUUID();
  const ruleId = randomUUID();
  const trigger = {
    ruleId,
    revision: 7,
    sequence: '14234',
    process: { type: 'OutreachThreadReplyStateLog', to: 'awaiting_reply', dwellSeconds: 86400 },
  };
  const trigDigest = digest(trigger);
  const rowSha = createHash('sha256').update(`row:${runId}:${rel1}`).digest('hex');
  const updatedIds: string[] = [];

  const fakeDb = {
    schema: 'eigos_test_205',
    async query(sql: string, params: unknown[] = []) {
      if (sql.startsWith('LOCK TABLE') || sql.startsWith('SET LOCAL TIME ZONE')) return { rows: [], rowCount: 0 };
      if (sql.includes('row_security_active')) return { rows: [], rowCount: 0 };
      if (sql.includes('FROM eigos_test_205.workflow_runs w')) {
        return {
          rows: [
            {
              id: runId,
              request_id: `process-rule:${trigDigest}`,
              digest: trigDigest,
              body: {
                name: 'OutreachAwaitingReplyD1DwellRule',
                revision: 0,
                steps: [{ name: 'Action', action: 'CheckOutreachSilence', input: { thread: { object: true } } }],
              },
              target: 'OutreachThread',
              trigger,
              sha256: rowSha,
              untouched: true,
            },
          ],
          rowCount: 1,
        };
      }
      if (sql.startsWith('UPDATE eigos_test_205.workflow_runs SET release=')) {
        const ids = params[1] as string[];
        updatedIds.push(...ids);
        return { rows: [], rowCount: ids.length };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    },
  };

  let verifiedDepCount = 0;
  const review: ReviewedDwellContinuity = {
    installationId: 'mdn-company-online-dwell',
    baseRelease: rel1,
    targetRelease: rel2,
    runs: [{ id: runId, sha256: rowSha }],
    async verifyDependency(dep) {
      verifiedDepCount += 1;
      assert.equal(dep.action, 'CheckOutreachSilence');
      assert.equal(dep.functionName, 'CheckOutreachSilence');
      assert.equal(dep.binding, live.bindings.functions.CheckOutreachSilence);
      return true;
    },
  };

  const advanced = await advanceReviewedDwellQueue(fakeDb as any, {} as any, live, next, review);
  assert.deepEqual(advanced, [runId]);
  assert.deepEqual(updatedIds, [runId]);
  assert.equal(verifiedDepCount, 1);
});
