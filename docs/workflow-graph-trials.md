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
