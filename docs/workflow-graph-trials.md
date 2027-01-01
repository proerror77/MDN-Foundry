# Workflow graph experiments

Call `trial_workflow_graph` with the exact active workflow ID, revision and **string** generation.
A legacy generation of `"0"` permits an experiment only. Never replace an absent generation with zero.
This endpoint evaluates complete deterministic sequences, including repetitions, conditions and result
bindings. It rejects a cognitive tail that it cannot execute. Model trials retain their separate clearance,
budget and ledger requirements.

```json
{
  "workflowId": "f48d8545-0928-410b-9aba-7c58bf70af35",
  "baseRevision": 1,
  "expectedGeneration": "1",
  "variants": [{"name":"once","steps":[{"name":"stamp","action":"Stamp","input":{"record":{"object":true}}}]}],
  "cases": [
    {"name":"a","split":"train","object":{"type":"Ticket","id":"A"},"revision":2,"assertions":[{"property":"checked","equals":true}]},
    {"name":"b","split":"holdout","object":{"type":"Ticket","id":"B"},"revision":1,"assertions":[{"property":"checked","equals":true}]}
  ]
}
```

Use distinct authorized target objects for training and holdout. Freeze checks before comparing candidates.
Each arm evaluates the same cases in separate temporary Scenarios rolled back to savepoints. Merges, reviews,
external effects and functions without the runtime's offline evaluation capability are prohibited. The deadline
is 15 seconds, with at most five challengers, twenty cases and 240 expanded Actions. The result measures
actual Action attempts and elapsed milliseconds. Action count is a unit of work, not a dollar estimate.
An execution failure never counts as a successful assertion. A passing replay does not establish live adoption.

Read `get_workflow_graph_receipt` with `{receiptId}` as the original actor. The digest covers the full receipt
except `receiptDigest` using mdn-jcs-v1. Readback checks owner, Ontology, current grants, original release,
baseline and pinned object revisions. A new receipt requires a new experiment. Receipt storage is append-only.
Run the existing online storage upgrade before enabling these endpoints for an older database.

For the optional property experiment, use `trialKind: "graph"` in `prepare_evolve_ontology_branch`, binding
the graph receipt ID and digest together with the existing impact and revision pins. Supply the returned
`{branchId, branchRevision, candidateDigest}` as `branch` on a new graph trial. The baseline uses the live
projection, while each challenger sees the prepared branch in its own temporary Scenario. Mismatched input
versions or values stop the experiment. A branch trial cannot authorize live publication. After separate
Ontology review and release, trial the workflow against that new active release.

## Workflow step input classification

Both forms of `trial_workflow_step` accept an optional top-level `classification` for all inputs,
including `full_workflow` cases. You must hold every listed marking and your client must permit
the label. Foundry takes the highest sensitivity and combines all compartments, so the input
label can only tighten model access. The returned and stored receipt requires that combined clearance.

## Mixed Action and cognitive workflows

Use `trial_workflow_step` for an ordered Action sequence ending in a configured cognitive proposal.
Opt in with `execution: {mode: "full_workflow", expectedGeneration: "1"}`. Omission retains the
previous single-step behavior. For each inline challenger supply `name`, optional replacement
`steps` and optional prompt or model overrides. The baseline always uses the recorded steps.
Use one explicitly versioned `object` and matching single-element `evidence` array per case.
Set `split` to `train` or `holdout`, and include a target `object_property` equality assertion.
Fixture edits and inline evaluation functions are not mixed with pinned objects.

The caller must set `budget.maxCalls`, `budget.maxCostUsd` and `budget.maxConcurrency: 1`.
Existing model clearance, egress and configured ledger gates still apply. The per-trial cost
limit stops subsequent calls once measured spend reaches the limit. It is not a reservation for
future tokens. Use a provider or ledger ceiling for hard spend limits. An overrun marks the
budget exhausted. Missing model authority does not permit a deterministic-only fallback.

Each prefix and proposal share one temporary Scenario. The trial stops at proposal validation
without approving or merging the result. The receipt includes the pinned publication, arm
digests, evidence splits and a per-cell prefix summary. Read it back using
`get_trial_workflow_receipt`. Check the input, result and receipt digests, every cell's status,
validation, assertions, required accounting evidence, and budget before considering adoption.
Replay never confers publication authority.

## Related-object guards

A host may opt a specific Ontology, target and Action into a deterministic related-key
contract. Set `FOUNDRY_WORKFLOW_RELATED_GUARDS` to a JSON array on the trial, publication
and execution hosts. Leave it unset to disable new guards. A host operator must first
verify that the Action uses exactly this key and that the listed target values have
no required work when the related row is absent. Example configuration follows.

```json
[{
  "ontology": "Example", "target": "Page", "action": "ResolveCheck",
  "property": "role", "values": ["secondary"], "relatedType": "Check",
  "idPrefix": "check-", "maxIdLength": 80,
  "assertProperty": "status", "from": "active", "to": "resolved"
}]
```

The only promotable change adds the following field to the single original step,
which must bind the target object directly as its only argument. Repetition, an
additional condition, cognitive proposals, branch trials and downstream steps
are excluded.

```json
{"skipIfUnrelated":{"property":"role","values":["secondary"],"relatedType":"Check","idPrefix":"check-","maxIdLength":80}}
```

Every case for this Action, including an ordinary `when` control, must retain its
target assertions and add a matching related check.

```json
{"relatedAssertion":{"type":"Check","idPrefix":"check-","maxIdLength":80,"property":"status","expected":"resolved"}}
```

`expected` is either the configured source or destination value, or JSON `null`
for proven absence. The runtime checks the full prefix plus target ID against
the stored projection and Scenario overlay. A filtered lookup cannot prove
absence. An oversized key prevents skipping and cannot support a trial assertion.
The worker holds the edit lock through a skip and cursor update. Skips are
reported separately in `skippedSteps` without fabricating Action receipts.

The receipt pins `relatedContractDigest`. Each successful related cell includes
`relatedBeforeDigest` over the target input and related state, `relatedAfterDigest`
over the related reference, revision and asserted value (or absence), and
`relatedCounterexample` for a real transition on a matching target. A failed
related assertion uses index `assertions.length`. Promotion rechecks access and
input state. Both arms must pass with identical target and related results.
Training and holdout each need a saved Action and a retained transition.
Only an independent reviewer can promote. The automatic policy cannot grant
this authority. Workers recheck the original publication and receipt contract
before skipping. Roll back to the prior unguarded publication if policy changes.
A rollback restores the workflow definition only. It does not reverse past edits.

Guarded publications are pinned to an exact Ontology release. Drain pending runs
before an upgrade. After a release change, restore the compatible unguarded
baseline, then trial and independently approve the guard against that release.
Even a compatible successor cannot reuse evidence from its predecessor.
