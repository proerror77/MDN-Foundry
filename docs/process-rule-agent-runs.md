# Start an agent run from a process rule

When a process transition matches, the owner gets an inbox notification. Its external delivery starts one released MDN-Agents workflow. MDN-Agents creates the run, session, grant and approvals. The change subscription bridge still only wakes existing sessions.

## Configure the installation

1. Upgrade storage online or in maintenance mode. Upgrade every gateway and worker before registering a target. Mixed versions cannot deliver this type safely.
2. In MDN-Agents, release a workflow with `trigger_type: api`. Give a dedicated ingress subject only the `run_starter` role within its tenant. Keep this subject and tenant stable across retries. The receiver scopes each key to both. Keep this credential separate from the session bridge token.
3. Put that token in the worker's existing Source secret store. Authorize the secret reference for the owner, ontology and target through the notification egress grant or scoped `FOUNDRY_NOTIFICATION_EGRESS_SECRET_ALLOWLIST`. The saved rule principal needs access at delivery time too.
4. Call `register_notification_egress_target` in the rule owner's ontology. Replace the URL placeholder with the origin of the intended MDN-Agents installation and use the released definition's UUID.

```json
{
  "name": "ticket-review",
  "egressType": "agent_run",
  "url": "<Agents origin>/api/workflow-runs",
  "workflow": "624e1c30-4c20-4010-9578-0aba358e5c76",
  "bearerTokenSecretRef": "ticket-review-starter",
  "dailyDeliveryLimit": 40
}
```

Only enabled registrations in this registry can start runs. A static webhook, wildcard or default target cannot authorize one. The daily limit is mandatory. Each POST, including a retry, consumes one slot against each limit on the UTC day the worker reserves it, even if the request leaves just after midnight.

## Allow a private Agents endpoint

Public destinations require HTTPS. An `agent_run` target can also use the session bridge’s network policy when its scheme, hostname and effective port match `FOUNDRY_AGENTS_API_URL`. A different hostname pointing at the same IP does not match. Always register the exact path `/api/workflow-runs` without a query or fragment.

Set the following in **both the gateway and the worker**. Replace the placeholders with the values for the intended installation.

```sh
FOUNDRY_AGENTS_API_URL=https://<Agents host>:<port>
FOUNDRY_AGENTS_ALLOWED_HOSTS=<Agents host>
FOUNDRY_AGENTS_ALLOWED_CIDRS=<private network in CIDR notation>
FOUNDRY_AGENTS_ALLOW_PRIVATE_HTTP=false
```

- List the DNS name in `FOUNDRY_AGENTS_ALLOWED_HOSTS`. Names ending in `.local` or `.internal` require a host entry. Without a CIDR list, an allowed name can resolve to any standard private address.
- Use `FOUNDRY_AGENTS_ALLOWED_CIDRS` to limit private addresses to specific networks. A private IP literal needs a matching range. For a literal, omit the host entry.
- Prefer HTTPS. Private HTTP requires `http` in both URLs and `FOUNDRY_AGENTS_ALLOW_PRIVATE_HTTP=true`. A matching loopback origin follows the bridge’s loopback rule. For a separate loopback test endpoint, set `FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP` in both processes.

The gateway checks the URL and every DNS answer at registration. The worker checks every answer again on each attempt, including retries, and connects only to an address checked for that attempt. DNS can rotate between allowed addresses. A single refused address stops delivery. Link-local and metadata addresses are always blocked. Foundry never follows redirects. These settings do not grant access to ordinary or Feishu webhooks. The worker uses the registered `run_starter` secret for this route. Keep the bridge token separate.

To revoke access for one target, submit the same registration with only `enabled` set to `false`. This works even during a DNS outage. Enabling the target again requires a fresh address check. To withdraw private access for the installation, remove the matching host **and** network grants in both processes. Remove the HTTP opt-in if used. If the bridge URL would no longer be valid, remove or change it too. This also affects session wakes. Apply the new configuration to both processes. An open delivery stops on the next attempt with `Agent run address denied by network policy`. A previous unknown outcome stays unknown until reconciled.

## Save the process rule

Use `save_rule` with a concrete process log from the current ontology.

```json
{
  "name": "Review acknowledged tickets",
  "enabled": true,
  "process": { "type": "TicketStatusLog", "to": "acked", "dwellSeconds": 60 },
  "notify": {
    "message": "Ticket review requested",
    "egressType": "agent_run",
    "egressTarget": "ticket-review"
  },
  "cooldownSeconds": 600,
  "dailyRunLimit": 20
}
```

Each trigger has its own delivery. Leave out `dedupKey` and `collapseWindowSeconds`. Manual emissions and storm alerts cannot start runs. You can still save the rule as disabled after removing its target. The process scanner applies the existing owner, scope, client clearance, trigger depth, scan and storm checks. An agent that edits the same object can create a new trigger outside Foundry’s trigger depth tracking. Choose a per-object cooldown, a rule daily limit and a target daily limit that bound the cost of this loop.

## What leaves Foundry

The worker sends `POST /api/workflow-runs` with the stored `delivery_id` as `Idempotency-Key`. It fixes the workflow and a digest of the URL and secret reference when queuing. It rechecks the target, live authorization under the saved client, transition visibility, and the enabled rule revision before each POST.

```json
{
  "workflow_definition_id": "624e1c30-4c20-4010-9578-0aba358e5c76",
  "title": "Foundry rule 9ed29fe1-f759-45a2-b34e-bdf8459b0ac5",
  "input_payload": {
    "source": "mdn-foundry",
    "ontology": "Support",
    "object": { "type": "Ticket", "id": "T-42" },
    "rule": { "id": "9ed29fe1-f759-45a2-b34e-bdf8459b0ac5", "revision": 1 },
    "process": { "type": "TicketStatusLog" },
    "sequence": "305"
  }
}
```

The inbox message, object properties, state values and release stay in Foundry. Put instructions in the workflow definition. The agent reads the current release through MCP under its own permissions and checks the result label against model clearance.

This run has no person. Use a Foundry server record with its own client or configure `without_person: service` for delegated MCP. Otherwise a later tool call can fail with `on_behalf_of_person_required`. That error appears in the MDN-Agents session. A successful start receipt only confirms the run exists.

## Check the outcome

Use `process_notifications` with the target or delivery state filter. The receipt ID identifies the remote run. Use `list_notification_delivery_attempts` with the notification ID for the ordered history. For a refusal, Foundry stores the explicit `code` field or `HTTP_<status>` and discards the response body.

| Answer | Delivery |
| --- | --- |
| 200 with run ID and status | Delivered unless the run is initializing or failed |
| 200 initializing | Check the same key once a minute until a receipt still says `initializing` at least six minutes after the first one. Manual checks do not shorten this window |
| 200 failed | Rejected with `run_failed` and the run ID. A manual retry is refused |
| 400, 401, 403, 404, 409 | Stop with the refusal code. A 409 with `idempotency_key_reused` means the request changed |
| 429, 5xx, connection failure or missing receipt | Retry with backoff, up to five attempts without a run receipt |
| Address denied by network policy | Stop immediately and record the refusal |

The two limits are independent. For example, after four 429s, the first initializing receipt still starts a full six-minute recovery window. Reaching either limit ends automatic retries. Only a 200 response with a run ID and a failed status confirms a failed run. An operator’s reconciliation stays in the history without counting as an attempt or a receipt.

A failed TCP connection or TLS handshake means no POST was sent. After the connection is ready, a network error leaves the outcome unknown, regardless of its error code.

A retry reuses the original key and bytes. MDN-Agents returns the existing run for that key. Before the first possible send the instance must still satisfy dwell. Once a request may have arrived, leaving that state does not cancel receipt recovery. If a later refusal, changed target, paused rule, access check or limit stops recovery, the outcome stays `delivery_unknown`. Transport errors use fixed codes such as `run_transport_error: TIMEOUT` and `run_transport_error: ENOTFOUND`.

To recover a delivery, first call `deliver_process_notification` with the original notification ID. For a rejected delivery, also set `allowRetryRejected` to true. This sends one request even during backoff or after the automatic limit. It still checks the active rule, registration, permissions, claim and daily limits. It cannot restart an exhausted retry schedule or a confirmed failed run. If replay is refused, verify the outcome in MDN-Agents before using `reconcile_process_notification` on an unknown delivery. Never issue a fresh key for an uncertain delivery.

## Roll back

Pause or disable these rules first. Keep the current workers running to settle pending deliveries. Check unknown outcomes in MDN-Agents and reconcile them. Verify that no open agent deliveries remain. Keep the rules disabled because the previous version rejects this rule type.

Before downgrading, replace **each** agent target in its original owner and ontology with a disabled ordinary webhook. Keep the exact name. Call `register_notification_egress_target` with these arguments for the example above.

```json
{
  "name": "ticket-review",
  "egressType": "webhook",
  "enabled": false,
  "url": "https://disabled.invalid/"
}
```

Omit the workflow, headers and all secret references. Verify that the replacement is disabled and has no credentials. Keep this registration in place throughout the downgrade, even for closed deliveries. Deleting it allows the previous worker to route a manual retry of a rejected delivery to a default webhook. A disabled registration blocks fallback. Remove it only after all gateways and workers run the new version again. The extra nullable columns can remain.
