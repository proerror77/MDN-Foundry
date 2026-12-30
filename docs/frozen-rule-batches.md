# Reviewing a disabled object rule in batches

A recovery operator can inspect a disabled live root-field watch without changing its matching state. Use the existing authorized runtime instance and the active model. Keep the pages private. Object digests are stable correlation keys, so they may be identifiable.

```ts
const pages = [await automation.previewFrozenRuleBatch(access, model, rule)];
while (!pages.at(-1)!.last) {
  pages.push(await automation.previewFrozenRuleBatch(access, model, rule, pages.at(-1)!));
}
const receipt = await automation.verifyFrozenRuleBatches(access, model, rule, pages);
```

Pass the rule's exact ID and revision. Each page contains at most 100 entries. An empty set has one empty page. Each entry identifies the digest of the object reference and its revision. The planned flag describes what the current trigger would request. The prior and canceled flags indicate any matching non-canceled and canceled workflow runs for this workflow and target across releases. Both flags can apply to the same target. Treat either as a reason for separate review. No receipt permits dispatch, changes a rule cursor or enables the rule.

An enabled live `onModified` rule can monitor up to 10,000 matching objects. Each scan submits at most 100 triggers (including removals) to the existing cooldown, rate, daily and storm controls. Those controls may suppress triggers or pause the rule. When more triggers remain, the worker commits only the observations processed in this batch and leaves the checkpoint in place. The next scan reads the latest visible state, so intervening edits can coalesce. The 100-object limits for Scenario previews and [due-time rules](object-due-clock.md) still apply.

The preview requires the original actor, read and write scopes, definition visibility, matching visibility, an authorized workflow and the current release. The runtime rejects scenario, historical and relationship queries, related field watches, unmatched prior membership requiring removal, or history that needs additional visibility checks. The final verification re-evaluates each page within a single read-only repeatable-read transaction. It also pins the owner's commit, rule cursors, workflow publication, target revisions, prior match state and scoped history. Each call reads the entire membership in native query pages up to the existing 10,000-object diagnostic ceiling. Only the requested page is planned during continuation. The database aggregates history into fixed-size fingerprints and returns at most one workflow history summary per visible target. Before returning a page or receipt, the runtime checks the original actor and caller again in a separate read-only transaction so revocation during the scan takes effect.

Keep the same Automation instance. It retains page hashes for up to five minutes with a limit of 128 unfinished reviews. A continuation or final verification consumes its position once. On a conflict, interruption, restart or permission change, discard the sequence and start again. Preserve the pages along with the receipt in the operator's private evidence folder. The receipt digest covers the ordered list of page digests with the runtime's canonical digest. It is a snapshot for reconciliation. It cannot certify later state, authorize a write or replace business outcome evidence.
