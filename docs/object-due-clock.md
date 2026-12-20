# Time-based object rules

Use the optional `dueAt` field of `save_rule` when an object becomes actionable as time passes even if no new edit occurs. Existing rules retain their change-driven semantics.

For example, publish a one-step workflow targeting `Event` with the local Action `CompleteEventIfPast`. Bind `event` to `{"object":true}`, `expectedRevision` to `{"property":"$revision"}` and `graceMinutes` to `{"literal":30}`. Substitute the published workflow UUID below.

```json
{
  "name": "Complete confirmed events after the grace period",
  "workflow": "9ecbd5ab-0f2f-4555-b151-905fc48bbe6a",
  "enabled": false,
  "query": { "type": "Event", "where": { "status": "confirmed" } },
  "dueAt": { "property": "window.endAt", "graceSeconds": 1800 }
}
```

- Use a live root query with a stored string of format `date-time`. Struct fields are supported. A timestamp requires UTC or an explicit offset. Missing optional timestamps stay unscheduled. Grace is an integer from zero (default) through 31,536,000 seconds. No historical query, relationship source, modification watch or removal trigger is allowed.
- The existing indexer rechecks elapsed time every 30 seconds while running. The database clock is authoritative. The first scan includes overdue objects. No delayed run is created for a future event. Restrict the **entire visible query** to 100 objects or fewer, including future and undated objects. Exceeding this bound fails the whole scan before cursor advancement or dispatch and enters ordinary rule failure handling.
- The rule requires read and write scopes, object and property visibility, and a published, single, unconditional local Action bound to the object and revision. Publish or rebind on the active Ontology release even in legacy mode. The Action must enforce its own business invariants. Proposals, external effects, source-backed functions and repeated steps are excluded.
- Execution rechecks the rule, publication generation, active release, authorization, live predicate, object revision and due time before freezing inputs and in the Action commit transaction. Stale work cannot write. If the object changes while queued, a later scan can arm the new eligible revision. A committed Action for an unchanged due time stays deduplicated while the match persists, including an edit that only advances the revision. Inspect `inspect_workflow_evidence` for `verified`, `no_op` or `unproven` effects. A successful run alone does not prove a business change.
- Before enabling, verify all workers support the contract. Disable and drain the old change rule and any local compensation job for this predicate. Check the backlog and limits, then enable the saved rule using its ID and revision. Changing a rule resets its match set. After publication changes, inspect canceled work before explicitly rearming. For rollback, disable and drain the clock rule **before** switching workers to older code. Never run both schedulers together.
