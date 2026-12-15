# Evolve workflow LLM configuration

A cognitive proposal step can declare `llm: { model: { provider, name }, systemPrompt, noToolReminder? }`. The optional `noToolReminder` accepts a nonblank string. Omit the field to leave it absent. Both text fields preserve their original characters, including leading and trailing whitespace. The proposal's `goal` supplies the task prompt in the existing Scenario instructions and context.

## Staged installation

To switch Rule workflow resolution for individual Ontologies hosted by one process, set `FOUNDRY_RULE_PUBLISHED_WORKFLOW_ONTOLOGIES` to their comma-separated Ontology IDs with process-wide resolution unset or `legacy`. Set it on every role that saves, previews or scans Rules. Publish and verify the exact bound workflow revisions beforehand. The setting applies to Rules bound to a Workflow. Other Ontologies retain legacy resolution, and configured-model admission and workflow history remain governed by the process-wide mode. Remove the scoped setting and restart the affected roles to resume legacy resolution. Queued runs keep their stored bodies.

Configured execution is available to an isolated installation with `FOUNDRY_RULE_WORKFLOW_RESOLUTION=published-v1`, the actual installed driver supplied to the gateway and Automation, and configured workflow execution explicitly enabled when constructing the worker. Standard process startup has no configured driver wiring. The staged route is the published Rule entry point. Direct draft and direct published runs reject configured steps. Unconfigured workflows continue to use the installation model and the driver's existing `run` method.

On save, publication and dispatch, admission requires an active `model_clearances` record for the workflow owner and exact provider/model, with coverage of the Ontology classification and the published target's classification when known. The installed driver must declare the same pair and implement `runConfigured`. The runtime rechecks the original active Ontology release, effective destination, current grant and data classification at model boundaries through `ModelEgress`. The driver receives the effective configuration and workflow identity in its fourth argument. The fifth argument authorizes each provider turn or retry immediately before sending. The configured proposal tool surface rejects separate declared model or source routes and withholds the Compute bridge.

## Queue and provenance

Rules pin the accepted immutable workflow revision, exact body and original Ontology release. A durable digest links the workflow run and its original cognitive task. The worker re-resolves the pinned revision, compares the queued body and step identity, and checks the task goal and assigned Scenario. A later draft or publication leaves already queued work on its accepted revision. A missing or mismatched pin, unavailable model capability or revoked clearance fails before an unauthorized send.

A configured attempt records a `workflow-model` event alongside its runtime `model` events. The provenance event records the workflow ID, revision and step, the effective provider and model, and the configuration digest. Existing runtime model events still record model lifecycle. The result includes the configured provenance, and the legacy result retains its existing model report. The configured driver receives the reminder as `configuration.noToolReminder` when present. Execution traces omit the raw system prompt and reminder and carry the digest as evidence of the configuration used.

The configuration digest covers `{ model: { provider, name }, systemPrompt, noToolReminder? }`. It uses Foundry's existing `digest` in `packages/core/identity.ts`, SHA-256 over its canonical UTF-8 representation. A supplied reminder participates in the workflow body digest and the configuration digest. Revisions saved without a reminder retain the same canonical bytes and digests. Receivers treat these digests as opaque. Independently verified Evolve artifacts and receipts use the separately specified `mdn-jcs-v1` algorithm.

## Restore a published revision

A definition manager with `ontology:write` can call `POST /ontology/services/rollback_workflow` for a Workflow in their selected tenant and Ontology. Use `id`, the desired historical `revision` and its recorded `targetType`, the `publicationGeneration` string from the current `workflows` entry as `expectedGeneration`, and a fresh UUID as `requestId`. The current generation is available even after a withdrawal. Normal `publish_workflow` still requires the exact current draft.

Rollback requires a recorded publication of the same immutable body and target. It checks dependency compatibility, permissions and configured model admission on the active release before storing the exact body and revision. The pointer and append-only receipt commit together. The draft and queued runs keep their original bodies. This operation can also restore a recorded revision from a withdrawn state or restore the later revision after a rollback.

Keep the request ID and original input until the receipt arrives. Retrying with the same authorized actor and input returns the original receipt, including its revision, body digest, release, target and generation. A new operation with a stale generation fails, even after the pointer returns to the same revision. If a legacy pointer has no publication event, Rules can still resolve that pointer under the existing runtime checks. The immutable saved body alone gives no rollback eligibility. An authorized normal publication establishes an eligible checkpoint for its exact current draft.

## Rollout gates

The local fixture proves admission, revision pinning, driver handoff, clearance enforcement and Scenario readback with a synthetic model. Production admission requires Forge driver integration, the deployed inventory and Section 9 parity and recovery evidence, and separately authorized rollout. Real provider sends also depend on Wave 1 item 132 / PR-W1-2 reservation and delivery gates and the Item 137 budget authority decision.

## Structural changes and runtime evidence

Keep structural edits separate from the cognitive candidate path. A structural preview pins the workflow and its published revision and validates the complete ordered Action list, including bindings to earlier steps. The proposal retains its merge, reviewer and validation controls. An isolated draft is a separate review target. Never publish a structural draft on the strength of a prompt trial.

Publication history establishes which revision was active. Its adoption requires execution evidence from that publication, excluding drafts, queued work from an earlier generation and other owners. Check both the baseline and the candidate before interpreting a difference. A rollback recommendation must carry the current publication generation and still requires an explicit authorized operator decision. Missing historical evidence cannot support an automatic decision.
