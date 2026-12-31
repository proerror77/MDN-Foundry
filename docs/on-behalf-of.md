# Run MCP calls for a person

Delegation is optional. Calls without the signed header keep their normal identity.
When MDN-Agents supplies a signed subject, Foundry derives the person's owner from the verified issuer, tenant and subject.
The service keeps its existing client ID, scopes, MCP profile, expiry and clearance cap.
Foundry records each accepted request in `on_behalf_of_audit` with the time, client, key ID, service owner and person owner.

## Prepare the installation

1. Upgrade Foundry storage in online or maintenance mode. Install the new runtime on every gateway and worker before enabling the header. An older gateway can ignore the header and run as the service.
2. Use a dedicated service client with a JWT Bearer token. Confirm its client ID and owner digest from Foundry's authenticated identity. Personal account and member tokens cannot delegate.
3. Grant each person access in Foundry. A person without grants gets nothing. Grants must allow each operation for both the person and the service. Both need each marking. Organization access uses the weaker of their two roles. Groups and row policies use the person's identity.
4. Move required data from the service's private scope into an organization both can read or into the shared scope. A delegated call can use the person's private scope. It cannot read the service's private rows.
5. Move automation that approves, publishes, registers callable components or changes model traffic to a separate client before registration. Use that separate client to set bundle policies and to record evaluations that require an evaluator other than the creator. Keep it unregistered for delegation.
6. Create an Ed25519 key pair. Keep the PKCS#8 private key in the MDN-Agents secret store. Anyone holding it and the service token can act for any person within the service limits. Give Foundry only the public key in SPKI PEM format.

Run the following with the installation administration role. Replace the variables with the verified client ID and owner digest.

```sh
manage-installation on-behalf-of add "$CLIENT" "$SERVICE_OWNER" agents-1 public.pem
manage-installation on-behalf-of show "$CLIENT"
```

Configure the matching MDN-Agents streamable HTTP server with its service token, signing key reference and key ID. Start with `without_person` set to `refuse`. Check two different signed-in people against a known row and verify the audit entries. Foundry does not learn that a person has left. Revoke their grants and group memberships when they leave.

## Requests and decisions

MDN-Agents sends a fresh compact JWS in `X-Foundry-On-Behalf-Of` on each MCP request. The signed subject is bound to the exact Bearer token. Maximum lifetime is 60 seconds with five seconds of clock tolerance. See the [shared test vectors](../contracts/on-behalf-of/mdn-on-behalf-of-v1.json). Never use the fixture key outside tests.

A header on a non-MCP route returns 400. Invalid assertions return 401 with `invalid_on_behalf_of`. An ineligible client, owner or token returns 403 with `on_behalf_of_not_allowed`. An unsuccessful check never falls back to the service. Use personal sign-in for approval, rejection and publication. An agent may read, answer or cancel only its own client's tasks for that person. Tasks without a client binding stay inaccessible to delegated calls.

A registered client cannot approve, reject, publish or record human sign-off, even when it calls as the service without the header. This restriction remains after key retirement. The same rule covers decisions made by a Scenario review Action, whatever its name. Registered clients cannot set bundle policy or record any evaluation that requires an evaluator other than the creator. Other automated evaluations remain available.

When naming Actions, reserve the prefixes `Approve`, `Reject` and `Publish` for decisions. Delegated calls refuse these prefixes with either case for the first letter, followed by an uppercase letter, an underscore or the end of the name. This name check applies only to calls for a person. A scheduled service can still run an ordinary Action such as `PublishReport`.

## Model clearance

For a model run by MDN-Agents, `ontology_check_model_clearance` reports the service's grants in `cleared` and `clearedModels`. The same call reports what Foundry can execute in `allowed` and `allowedModels`. Foundry requires an installed driver and a grant covering the data for both the person and the service. The policy digest includes both grants. A delegated clearance refusal identifies the missing grant in `deniedBy`.

`ontology_list_cleared_models` lists the joint grants for workflow selection. Foundry checks the lower sensitivity and the shared compartments again when it runs a step, including a step already in the queue.

## Audit retention

Each accepted signed request adds one row to `on_behalf_of_audit`. Foundry does not expire these rows. Set a retention period under the installation's audit policy. An installation administrator can archive rows before the approved cutoff and remove only those rows. For example, in psql set the search path to the installation schema and set `cutoff` to the approved timestamp. Verify the count and archive before running the deletion.

```sql
SELECT count(*) FROM on_behalf_of_audit WHERE accepted_at < :'cutoff'::timestamptz;
DELETE FROM on_behalf_of_audit WHERE accepted_at < :'cutoff'::timestamptz;
```

## Rotate and roll back

Register a second key under a new ID, switch MDN-Agents to it and confirm that the audit shows the new ID. Then retire the original key. At most two keys can be active.

```sh
manage-installation on-behalf-of add "$CLIENT" "$SERVICE_OWNER" agents-2 next-public.pem
manage-installation on-behalf-of remove "$CLIENT" agents-1
```

To roll back, first remove `on_behalf_of` from MDN-Agents and verify that it sends no signed header. Ordinary calls then use the service identity. Remove each remaining public key in Foundry and confirm that `show` lists no key IDs. Foundry retains the client-to-owner binding to protect saved and queued work. Keep the upgraded workers until that work has drained. Do not repurpose the client ID for another owner.
