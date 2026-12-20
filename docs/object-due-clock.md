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
- Use `preview_automation` as the original rule actor with a selected Scenario and optional `elapsedSeconds`. The clock planner compares the Scenario query against saved matches at database time plus elapsed seconds. Existing overdue objects can trigger without a Scenario edit. Future objects stay in `waiting` until their grace period ends. The preview rolls back simulated Actions and does not advance the rule or dispatch runs.
- Before enabling, verify all workers support the contract. Disable and drain the old change rule and any local compensation job for this predicate. Check the backlog and limits, then enable the saved rule using its ID and revision. Changing a rule resets its match set. After publication changes, inspect canceled work before explicitly rearming. Never run both schedulers together.

## Draining before upgrade or rollback

An admitted clock run pins its release in its execution fingerprint. Online activation and online rollback reject any unfinished clock run. Merely replacing its release would invalidate the fingerprint while its saved match suppresses another admission.

1. Under the maintenance lock, quiesce upstream changes. Leave the live rule enabled and the current indexer running to drain the queue. The standard indexer both scans rules and executes runs. Disabling the rule now invalidates pending work.
2. With full operational visibility across owners, check the target Ontology for unfinished clock runs. Bind `$1` to the Ontology ID and use the installation's actual schema in the read-only query below. Resolve failed work under the existing recovery procedure. Preserve run IDs and receipts.
3. Once the query returns no rows, gracefully stop the current indexers and recheck. If a racing scan admitted work, resume the original indexer and repeat. For a downgrade to code without clock support, disable the drained clock rule before starting older code.
4. Activate the replacement and rebind the published workflow on the exact release. Resume the compatible indexers, verify catch-up and receipts, then restore normal intake. Keep any legacy scheduler off while a clock rule is enabled.

```sql
SELECT state, count(*)
FROM installation_schema.workflow_runs
WHERE ontology = $1 AND length(request_id) > 128 AND request_id LIKE 'rule:due:%'
  AND state IN ('pending', 'working', 'waiting-proposal', 'waiting-approval', 'failed')
GROUP BY state
```
