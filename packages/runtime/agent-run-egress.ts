import { z } from 'zod';
import { Conflict, InvalidInput, digest } from '../core/identity.js';
import type { Database, Sql } from './database.js';
import type { ProcessNotificationRecord } from './process-notifications.js';

// Agents settles a stranded initialization only once it is older than five minutes.
// Poll once more past that boundary, but keep transport retries bounded separately.
export function agentRunAttemptLimit(httpStatus: number | null, code: string | null) {
  return httpStatus === 200 && code === 'initializing' ? 7 : 5;
}

export class AgentTargetUnavailable extends Conflict {
  constructor() { super('Agent run target is missing, disabled or of the wrong type'); }
}

export const agentBindingSchema = z.strictObject({ workflow: z.uuid(), destination: z.string().length(64) });
export type AgentBinding = z.output<typeof agentBindingSchema>;

export function agentDestination(url: string, secretRef: string) {
  return digest([url, secretRef]);
}

// Only an explicit registration in this owner and ontology can start a run.
// Keep the workflow and destination fixed even if the target name is reused.
export async function agentBinding(
  db: Database, owner: string, ontology: string, name: string, client: Sql, claimedLimit?: number,
): Promise<AgentBinding> {
  const row = (await db.query<{ workflow: string; url: string; bearer_token_secret_ref: string; daily_delivery_limit: number }>(
    `SELECT workflow, url, bearer_token_secret_ref, daily_delivery_limit FROM ${db.schema}.notification_egress_targets
      WHERE owner=$1 AND ontology=$2 AND name=$3 AND enabled AND egress_type='agent_run'`,
    [owner, ontology, name], client,
  )).rows[0];
  if (!row?.workflow || !row.bearer_token_secret_ref) throw new AgentTargetUnavailable();
  if (claimedLimit !== undefined && row.daily_delivery_limit < claimedLimit) {
    throw new Conflict('Agent run target daily limit was lowered during delivery');
  }
  return { workflow: row.workflow, destination: agentDestination(row.url, row.bearer_token_secret_ref) };
}

export function agentRunPayload(notification: ProcessNotificationRecord, workflow: string, revision: number): Buffer {
  return Buffer.from(JSON.stringify({
    workflow_definition_id: workflow,
    title: 'Foundry rule ' + notification.rule,
    input_payload: {
      source: 'mdn-foundry',
      ontology: notification.ontology,
      object: { type: notification.object.type, id: notification.object.id },
      rule: { id: notification.rule, revision },
      process: { type: notification.process.type },
      sequence: notification.sequence,
    },
  }));
}

// Only fixed codes leave the transport boundary. Native error messages can include
// the destination, certificate details or other configuration.
const connectionErrors = new Set([
  'ENOTFOUND', 'EAI_AGAIN', 'ECONNREFUSED', 'EHOSTUNREACH', 'ENETUNREACH',
  'CERT_HAS_EXPIRED', 'CERT_NOT_YET_VALID', 'ERR_TLS_CERT_ALTNAME_INVALID',
  'UNABLE_TO_VERIFY_LEAF_SIGNATURE', 'DEPTH_ZERO_SELF_SIGNED_CERT', 'SELF_SIGNED_CERT_IN_CHAIN',
]);
const transferErrors = new Set(['ECONNRESET', 'EPIPE', 'ETIMEDOUT', 'TIMEOUT', 'ABORT_ERR']);

export function agentRunTransportFailure(error: unknown) {
  const detail = error as (NodeJS.ErrnoException & { afterSend?: boolean }) | undefined;
  const unresolved = error instanceof InvalidInput && error.message.includes('did not resolve');
  if (error instanceof InvalidInput && !unresolved) {
    return { retry: false, afterSend: false, error: 'Agent run address denied by network policy' };
  }
  const code = unresolved ? 'ENOTFOUND' : detail?.code ?? '';
  // Socket bytesWritten can include buffered bytes before TCP connect succeeds.
  const beforeSend = connectionErrors.has(code);
  const safeCode = beforeSend || transferErrors.has(code) ? code : 'UNKNOWN';
  return { retry: true, afterSend: !beforeSend && Boolean(detail?.afterSend), error: 'run_transport_error: ' + safeCode };
}

const runResponse = z.object({ id: z.uuid(), status: z.string().regex(/^[a-z][a-z0-9_]{0,63}$/) });
const errorCode = z.string().regex(/^[A-Za-z][A-Za-z0-9_.-]{0,79}$/);

export function agentRunReceipt(status: number, bytes: Buffer) {
  let json;
  try { json = JSON.parse(bytes.toString('utf8')); } catch { /* A missing receipt cannot prove delivery. */ }
  const result = (outcome: 'delivered' | 'delivery_unknown' | 'business_rejected' | 'transport_rejected',
    resultingState: 'delivered' | 'delivery_unknown' | 'rejected' | 'pending',
    code: string | null, receiptId: string | null, retry = false) =>
    ({ outcome, resultingState, httpStatus: status, businessCode: code, receiptId, error: code, retry });

  if (status === 200) {
    const run = runResponse.safeParse(json);
    if (!run.success) return result('delivery_unknown', 'delivery_unknown', 'invalid_run_receipt', null, true);
    const { id, status: state } = run.data;
    if (state === 'failed') return result('business_rejected', 'rejected', 'run_failed', id);
    if (state === 'initializing') return result('delivery_unknown', 'delivery_unknown', 'initializing', id, true);
    return result('delivered', 'delivered', null, id);
  }
  if (status >= 500 || (status >= 200 && status < 300))
    return result('delivery_unknown', 'delivery_unknown', 'HTTP_' + status, null, true);
  const parsed = errorCode.safeParse(json?.code ?? json?.error?.code ?? json?.error);
  const code = parsed.success ? parsed.data : 'HTTP_' + status;
  return result('transport_rejected', status === 429 ? 'pending' : 'rejected', code, null, status === 429);
}
