import assert from 'node:assert/strict';
import { digest } from '../../../packages/core/identity.js';
import type { QueryAttemptControl, QueryAttemptTarget } from '../../../packages/runtime/query-execution/contracts.js';
import type { Dispatch, Launch, StopEvidence } from './stop-supervisor.js';

/** Private fixture composition. Only the local supervisor's IPC response supplies the receipt. */
export function bindVerifiedStop(control: Pick<QueryAttemptControl, 'settle'>, target: QueryAttemptTarget,
  launch: Launch, dispatch: Dispatch) {
  assert.equal(target.fence.id, dispatch.attemptId);
  return async (evidence: StopEvidence | undefined) => {
    assert.ok(evidence, 'Missing physical-stop evidence');
    assert.deepEqual(evidence.launch, launch);
    assert.deepEqual(evidence.dispatch, dispatch);
    assert.deepEqual(evidence.connected, Object.values(launch.members).map(member => member.id).sort());
    assert.deepEqual(Object.keys(evidence.exits).sort(), Object.keys(launch.members).sort());
    for (const role of ['client', 'scheduler', 'executor'] as const) {
      const exit: StopEvidence['exits'][typeof role] = evidence.exits[role];
      assert.deepEqual(exit.identity, launch.members[role]);
      assert.equal(exit.exitCode, 137);
      assert.ok(Date.parse(exit.finishedAt) >= Date.parse(exit.identity.startedAt));
    }
    assert.ok(Date.parse(evidence.exits.scheduler.finishedAt) >= Date.parse(evidence.exits.client.finishedAt));
    assert.ok(Date.parse(evidence.exits.executor.finishedAt) >= Date.parse(evidence.exits.scheduler.finishedAt));

    // Bind the store's idempotent settlement to the whole certificate. A different
    // certificate cannot replay the same settlement, even if its outcome is identical.
    const hash = digest({ target, evidence }).slice(0, 32);
    const settlementId = [hash.slice(0, 8), hash.slice(8, 12), '4' + hash.slice(13, 16),
      '8' + hash.slice(17, 20), hash.slice(20, 32)].join('-');
    return control.settle(target, { settlementId, outcome: 'cancelled', retry: false, usage: null });
  };
}
