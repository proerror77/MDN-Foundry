# From Workflow trials to production evidence

On existing installations, run the online storage upgrade even if graph trials were already enabled.
The separate `workflow-revision-provenance-v1` step adds missing revision metadata and validates the
source constraint. Legacy rows get the same `manual` default as a maintenance upgrade, with no inferred
source reference, base revision or promotion. If lock acquisition times out, retry the upgrade under
lower load. Incompatible existing column definitions or checks require operator review.

Use `inspect_workflow_evidence` with an optional `workflowId` or page using `limit` and `cursor`.
`runLimit` bounds the recent sample for each publication. Treat the sample as incomplete for population
estimates. A missing or inaccessible object is omitted. A visible object can have redacted step details.
The returned object revision is **current**, for pinning a new trial. The run carries its own admission
generation, revision, actor, state and timestamps. `attribution.unattributed` counts executions lacking a
matching historical publication, including drafts. Generation zero cannot establish adoption.

A definition manager with task read access may use the HTTP-only `adjudicate_published_workflow_run`
to record a decision for one completed visible run, including the very first publication.
Supply `workflowId`, `baseRevision` (the current published revision), `expectedGeneration` (a string),
`runId` and boolean `accepted`. A separate reviewer must act. A successful run alone yields no judgment.

Run [the paired experiment](workflow-graph-trials.md) first. For a normal publication, a second authorized
actor in the same scope calls `promote_workflow_graph` with the trial's exact `workflowId`, `baseRevision`,
`expectedGeneration`, `receiptId`, winning `variant` and a fresh UUID `requestId`. The caller needs
definition management and trial access. Another client ID for the same actor does not count. Identical
retries against the current promotion return the recorded result. A different request against the old
generation fails. Branch experiments cannot authorize publication.

Foundry re-reads the stored receipt, requires fresh object revisions and a live matching publication,
and rejects trials older than 24 hours. It selects candidates using training cases only, maximizing
repaired assertions, then actions saved, then ascending name in UTF-8 byte order. No baseline execution
may fail. All selected cases must pass. Previously passing cases cannot use more actions. The winner
must also improve on separate holdout cases. A failed holdout cannot elect a runner-up.

## Optional automatic policy

Default is off. An independent operator can provision `FOUNDRY_WORKFLOW_GRAPH_POLICY` as JSON in the
trusted Foundry service and worker environments. Use the operator's reviewed identity in `approvedBy`.
The host configuration is the authority for this preauthorization. Do not populate it from client input.
Only a trusted deployment path may install or change this policy. It is specific to one candidate body
and one baseline generation. Example with placeholder digests:

```json
{
  "owner":"org:process-team", "actor":"workflow-operator", "approvedBy":"release-reviewer",
  "ontology":"Example", "release":"<active release digest>", "workflowId":"f48d8545-0928-410b-9aba-7c58bf70af35",
  "baseRevision":1, "expectedGeneration":"1", "candidateBodyDigest":"<reviewed candidate digest>",
  "allowedActions":["Stamp"], "expiresAt":"2026-01-02T00:00:00Z", "autoRollback":true
}
```

Set `automatic:true` on promotion to request this path. Review every action and downstream automation
before allowlisting. Only declarative local creates and edits can qualify. The candidate can remove or
guard existing steps or reduce repetitions. It cannot expand action bindings or weaken an existing guard.
The policy must still match on the worker for automatic rollback. Rotation or expiry prevents rollback.

A promotion saves an immutable candidate revision, publishes it and schedules observation in one
transaction. The human draft and previously queued work keep their original snapshots. Inspect
`promotion`, `previousRuns` and `runs` for subsequent consumption. Compare independent decisions on
fresh matched cases. Guard against selection bias and missing evidence. The worker separately applies the
existing operational regression thresholds for failures, business acceptance, latency and settled cost.
An eligible regression can restore the previous revision through a new audited publication. This changes
future admission only. It does not undo earlier Action effects. Otherwise inspect the monitor alerts
and use the separately authorized rollback procedure. A rollback is never proof of business improvement.
