# Published Scenarios

An installation can register the exported `scenarioInterface`, `scenarioObjectType` and `scenarioReviewDefinitions` from `packages/ontology/scenario-definition.js` in its Ontology. The metadata projection exposes the owner, state, name, revision, expiry and synchronization conflict through the Scenario Interface. Sharing grants visibility to the selected identities. Revocation removes the Scenario from their queries and Object Sets.

## Simulate a model

Declare a numeric time series with `format: "eigos-timeseries"`. Each value is an array of at most 10,000 finite observations with strictly increasing timestamps. Window aggregates support sum, mean, minimum and maximum with an explicit size and step. A size greater than one and a step of one provide a moving mean when the aggregate is `avg`.

Publish a Function with `kind: "model"` and run it through a Function-backed Action. Overriding the inputs and applying the prediction in a Scenario leaves the formal graph unchanged. Compare its predicted properties with a baseline through the existing Scenario evaluation service.

## Review and merge

Submit, approve and reject use published Actions and inspect the same normalized metadata and exact revision. The reviewer must be invited and separate from the owner. Each decision records the reviewer and snapshot. An installation can supply a `scenarioDecisions` adapter in its runtime extensions. Its `parseDecision` validates installation-specific structured data before capture. Approvals without a decision need no adapter. A caller can select the memory type with `inspectReview<Memory>()`.

For an atomic approval and merge, the owner calls `SubmitScenarioReviewForMerge` with the reviewers and the exact published merge Action and inputs for the revision created by that submission. The authorized merge has a single `applyScenario` rule and no external effects. The reviewer calls `ApproveAndMergeScenarioReview` with the inspected revision and snapshot. The runtime rechecks the owner's current authority and source state. The approval, live changes and separate Action receipts commit together. A failed merge rolls back approval, and repeating a successful request returns its existing receipt. Ordinary resubmission clears prior merge authorization.

## Scale and permissions

Rebase reads the staged rows and their live versions together. Review batches live endpoints and relationship conflicts while checking visibility for both principals. A live merge rejects more than 10,000 changed objects or 10,000 changed links before writing. Ordinary object and relationship changes use set writes; deletions, document chunks and ordered Action replay retain their checks in the same transaction. The PostgreSQL capacity test compares one and 10,000 rows for rebase and two and 10,000 rows for independently reviewed merge, including edit history and undo state.

The public semantics follow [Ontology scenarios](https://www.palantir.com/docs/foundry/ontology/overview-ontology-scenario/), [persisted Scenario approval](https://www.palantir.com/docs/foundry/ontology/persisted-scenario/) and [Functions on models](https://www.palantir.com/docs/foundry/functions/functions-on-models/). Review receipts, bounded time-series storage and PostgreSQL operation limits are installation-runtime mechanisms.
