# Evolve workflow LLM configuration

A cognitive proposal step can declare `llm: { model: { provider, name }, systemPrompt, noToolReminder? }`. The optional `noToolReminder` accepts a nonblank string. Omit the field to leave it absent. Both text fields preserve their original characters, including leading and trailing whitespace. The proposal's `goal` supplies the task prompt in the existing Scenario instructions and context.

## Ontology context before execution

At the start of each model task the runtime builds a catalogue from that task’s published Ontology, grants and model clearance. Production proposals and both trial paths share this step. The model receives the target, mapped Interface attributes, both ends of relevant Links and the workflow’s permitted Functions and Actions. The context includes up to 64 visible field names per type and up to 16 nearby navigation links in addition to links between declared targets. A proposal must stay within its assigned Scenario and visible capability list.

Ordinary model tasks may use an Action in the initial catalogue or first request its exact definition through `describe_ontology`. A compact list of names does not establish the contract. Exact discovery applies the same property grants and Interface mapping filters without the 64-field summary limit. An explicit empty `actions: []` on a matching profile selects read-only tools, even when another term matches a broader profile. Omit the field to preserve open discovery. The runtime still enforces the caller’s permissions at execution. These model-tool checks do not apply to direct, non-model requests.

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

### Conditional Action execution

An ordered Action can have a `when` condition on a stored target property and a bounded `repeat` count. For example, this plan requests an account check only for qualified leads. The Action and property names illustrate a possible installation.

```json
{
  "steps": [
    {
      "name": "inspectLead",
      "action": "CheckExistingAccount",
      "input": { "lead": { "object": true } },
      "when": { "property": "qualified", "equals": true },
      "repeat": 1
    }
  ]
}
```

The condition is an equality check on the current target before each attempt. A prior Action can change that target. Conditions on different steps are independent, so use a stable discriminator for mutually exclusive routes. A masked or missing value cannot be treated as an explicit null. A later binding cannot depend on a conditional step which may have been skipped. A binding to a repeated unconditional step uses its last result. Repetition is limited to five executions per step and twenty expanded steps in total. It is separate from retrying the same execution after an interruption.

### Definition changes

Use a typed property suggestion to prepare a branch containing an optional string, number or boolean property. Require the original workflow base, active Ontology release, trial receipt and impact report to agree with the request. Read back the prepared candidate and review the diff. Branch submission does not approve, merge, or activate a definition. Changes to existing properties, links, actions and code still require the usual editing and review process. If a workflow depends on the new property, first finish the independent branch review and refresh the workflow base before testing the dependent steps.

### Operational and business monitoring

Monitoring is opt-in per publication. Keep a stable workflow ID for comparisons. A new independent fork has no comparable history until it has successive publications. New runs must have an admission-time publication pin. Do not infer a generation from timestamps or a matching revision number alone.

1. Read the exact workflow, baseline and candidate revisions and publication generation. Enable the monitor with `configure_workflow_monitor` using these four fields and `enabled: true`.
2. Record the outcome of a completed business case through `adjudicate_workflow_outcome`. For lead triage the human judgment is whether the recommendation matched the adjudicated outcome. Do not translate technical success into a human label.
3. Read `inspect_workflow_monitor` for the last worker observation and internal alerts. Missing business or settlement data remains unknown. Each alert is evidence for review. The worker never sends external messages or invokes rollback.
4. Disable the monitor explicitly or review a new publication separately. Before any manual rollback, confirm the publication generation is still current.

The default sampling interval is 60 seconds per due monitor, subject to worker backlog. Regressions in the human acceptance rate require at least three adjudications in each cohort and a decline of at least ten percentage points. Counts are per publication, so the same alert reason is recorded once per generation. The monitor compares aggregate cohorts, which can differ in case mix. Review the samples before attributing a change to the new workflow. The worker retries transient failures and suppresses an obsolete recommendation during the outage. A revoked grant or a stale publication stops observation.

The Workbench reads and records outcomes with the signed-in Foundry principal. That principal must already have access to the same workflow owner and publication as the Evolve MCP connection. A shared MCP connection does not delegate its permissions to the operator. Adjudication requires the displayed generation and both revisions. Refresh the comparison after a new publication. For branch review, both the original requester and the Foundry actor that prepared the branch are excluded, even if they have definition management rights.
