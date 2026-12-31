import type { LookupAddress } from 'node:dns';
import { isIP } from 'node:net';
import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import { Conflict, InvalidInput, digest } from '../core/identity.js';
import {
  agentsAddressDenial, agentsEndpoint, agentsNetworkOptions, isHardBlockedEgressIp, isHardBlockedMetadataHostname,
  type AgentsEndpoint,
} from './agents-network.js';
import { resolveValidatedAddresses, validateHttpJsonUrlBase } from './data-connections.js';
import type { Database, Sql } from './database.js';
import type { ProcessNotificationRecord } from './process-notifications.js';

class AgentRunAddressDenied extends InvalidInput {
  constructor(bridgeOrigin: boolean, protocol: string) {
    const settings = bridgeOrigin
      ? 'FOUNDRY_AGENTS_ALLOWED_HOSTS, FOUNDRY_AGENTS_ALLOWED_CIDRS'
        + (protocol === 'http:' ? ', FOUNDRY_AGENTS_ALLOW_PRIVATE_HTTP' : '')
      : 'FOUNDRY_AGENTS_API_URL';
    super('Agent run address denied by network policy. Check ' + settings);
  }
}

export type AgentRunRoute = { url: URL; endpoint: AgentsEndpoint } | { url: URL; allowLocalHttp: boolean };

// The configured origin grants only its network policy. The registered URL,
// run_starter secret, workflow and limits still belong to the saved target.
export function agentRunRoute(rawUrl: string, env: NodeJS.ProcessEnv, allowLocalHttp: boolean): AgentRunRoute {
  const url = URL.parse(rawUrl);
  if (!url || !['https:', 'http:'].includes(url.protocol) || url.href !== url.origin + '/api/workflow-runs') {
    throw new InvalidInput('An agent run target must point to /api/workflow-runs without credentials, query or fragment');
  }
  const base = foundryEnv('AGENTS_API_URL', env)?.trim();
  if (base && URL.parse(base)?.origin === url.origin) {
    try {
      return { url, endpoint: agentsEndpoint(base, agentsNetworkOptions(env)) };
    } catch {
      throw new AgentRunAddressDenied(true, url.protocol);
    }
  }

  // Other origins retain the webhook URL and DNS policy, including public DNS64.
  // Node skips lookup for literal IPs, so enforce the metadata block here too.
  try {
    validateHttpJsonUrlBase(rawUrl, allowLocalHttp);
  } catch {
    throw new AgentRunAddressDenied(false, url.protocol);
  }
  const host = url.hostname.replace(/^\[|\]$/g, '').replace(/\.+$/, '');
  const family = isIP(host);
  if (isHardBlockedMetadataHostname(host) || (family && isHardBlockedEgressIp(host, family))) {
    throw new AgentRunAddressDenied(false, url.protocol);
  }
  return { url, allowLocalHttp };
}

export async function resolveAgentRunAddresses(
  route: AgentRunRoute, lookup: (hostname: string) => Promise<LookupAddress[]>,
): Promise<LookupAddress[]> {
  // Keep an absolute DNS name absolute, even if the policy normalizes it for comparison.
  const { hostname, protocol } = route.url;
  if ('endpoint' in route) {
    const { endpoint } = route;
    const family = isIP(endpoint.hostname);
    if (family) return [{ address: endpoint.hostname, family }];
    const addresses = await lookup(hostname);
    if (!addresses.length) throw new InvalidInput('Agent run address did not resolve');
    if (agentsAddressDenial(endpoint, addresses)) throw new AgentRunAddressDenied(true, protocol);
    return addresses;
  }

  const addresses = await resolveValidatedAddresses(hostname, route.allowLocalHttp, lookup).catch(error => {
    if (error instanceof InvalidInput && !error.message.includes('did not resolve')) {
      throw new AgentRunAddressDenied(false, protocol);
    }
    throw error;
  });
  if (addresses.some(({ address, family }) => isHardBlockedEgressIp(address, family))) {
    throw new AgentRunAddressDenied(false, protocol);
  }
  return addresses;
}

const TRANSPORT_LIMIT = 5;
const MINUTE = 60_000;
const INITIALIZATION_WINDOW = 6 * MINUTE;

export async function agentRunAttempts(db: Database, notification: ProcessNotificationRecord, tx: Sql) {
  if (!notification.attemptCount) return { transport: 0, pollUntil: undefined, exhausted: false };
  // Operator decisions share the audit sequence but are neither attempts nor receiver receipts.
  const history = (await db.query<{
    decisions: number; initializing: number; first_init: Date | null; last_init: Date | null; failed: boolean | null;
  }>(
    `SELECT count(*) FILTER (WHERE operator_reconciliation)::int AS decisions,
            count(*) FILTER (WHERE receipt = 'initializing')::int AS initializing,
            min(recorded_at) FILTER (WHERE receipt = 'initializing') AS first_init,
            max(recorded_at) FILTER (WHERE receipt = 'initializing') AS last_init,
            bool_or(receipt = 'run_failed') AS failed
       FROM (
         SELECT recorded_at, operator_reconciliation,
                CASE WHEN operator_reconciliation IS NOT TRUE AND egress_type = 'agent_run'
                       AND http_status = 200 AND receipt_id IS NOT NULL THEN business_code END AS receipt
           FROM ${db.schema}.process_notification_delivery_attempts
          WHERE notification_id = $1
       ) attempts`,
    [notification.id], tx,
  )).rows[0]!;
  if (history.failed) throw new Conflict('The agent run failed. Retrying this delivery would return the same failed run');

  // Missing records after reservation still consume a transport attempt. Only an actual
  // initializing receipt at or beyond the deadline ends polling, even after worker downtime.
  const transport = notification.attemptCount - history.decisions - history.initializing;
  const pollUntil = history.first_init ? history.first_init.getTime() + INITIALIZATION_WINDOW : undefined;
  const ended = pollUntil !== undefined && history.last_init!.getTime() >= pollUntil;
  return { transport, pollUntil, exhausted: ended || transport >= TRANSPORT_LIMIT };
}

export function agentRunRetryAt(
  attempts: Awaited<ReturnType<typeof agentRunAttempts>>, initializing: boolean, now: Date,
): Date | undefined {
  // Even a manual call that switches categories cannot reopen an exhausted series.
  if (attempts.exhausted) return;
  if (initializing) {
    if (attempts.pollUntil !== undefined && now.getTime() >= attempts.pollUntil) return;
    return new Date(now.getTime() + MINUTE);
  }
  if (attempts.transport + 1 >= TRANSPORT_LIMIT) return;
  return new Date(now.getTime() + 2 ** attempts.transport * MINUTE);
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
const transportErrors = new Set([
  'ENOTFOUND', 'EAI_AGAIN', 'ECONNREFUSED', 'EHOSTUNREACH', 'ENETUNREACH',
  'CERT_HAS_EXPIRED', 'CERT_NOT_YET_VALID', 'ERR_TLS_CERT_ALTNAME_INVALID',
  'UNABLE_TO_VERIFY_LEAF_SIGNATURE', 'DEPTH_ZERO_SELF_SIGNED_CERT', 'SELF_SIGNED_CERT_IN_CHAIN',
  'ECONNRESET', 'EPIPE', 'ETIMEDOUT', 'TIMEOUT', 'ABORT_ERR',
]);

export function agentRunTransportFailure(error: unknown) {
  if (error instanceof AgentRunAddressDenied) return { retry: false, afterSend: false, error: error.message };
  const detail = error as (NodeJS.ErrnoException & { connectionReady?: boolean }) | undefined;
  const unresolved = error instanceof InvalidInput && error.message.includes('did not resolve');
  if (error instanceof InvalidInput && !unresolved) {
    return { retry: false, afterSend: false, error: 'Agent run address denied by network policy' };
  }
  const code = unresolved ? 'ENOTFOUND' : detail?.code ?? '';
  const safeCode = transportErrors.has(code) ? code : 'UNKNOWN';
  return { retry: true, afterSend: Boolean(detail?.connectionReady), error: 'run_transport_error: ' + safeCode };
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
  const parsed = errorCode.safeParse(json?.code);
  const code = parsed.success ? parsed.data : 'HTTP_' + status;
  return result('transport_rejected', status === 429 ? 'pending' : 'rejected', code, null, status === 429);
}
