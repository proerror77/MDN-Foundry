# Classification of gateway reads

MCP `tools/call` places the label in `result._meta["mdn.foundry/classification"]`.
HTTP reads of `GET /ontology`, JSON calls to `POST /ontology/functions`, `/ontology/services/*` and `/api/v2/ontologies/:ontology/sql/query` send the same JSON in `mdn-classification`.
Both include errors returned by the operation. An error can contain data from an earlier read.

```json
{"sensitivity":"CONFIDENTIAL","compartments":["HR"]}
```

Start with `INTERNAL` and no compartments. Start with `PUBLIC` instead for a client capped at `PUBLIC`.
Join every observed read across the request, including nested Functions, forks and data omitted from the response.
Take the highest sensitivity and the sorted union of compartments.
The [shared vectors](../contracts/classification/mdn-classification-v1.json) define valid labels and unknown results.

Treat a missing label as unknown. Do not send the result to a model with a clearance limit.
Foundry omits the label if the observation exceeds the initiating client's cap, exceeds the wire limit,
or cannot be measured. It logs one `classification_unavailable` warning with only the operation name.

## Coverage

The gateway records queries, SQL, Functions, code mode and filtered discovery.
Each component callback runs in the request that opened its session.
Materialization cursors contain only the snapshot ID and the number of scanned rows.
Restart pagination after an upgrade if a previous cursor returns an input error.
Named definitions contribute to the label, including the ontology, object types, interfaces, links, actions and Functions.
Discovery includes references in the returned contracts, such as Action results and Function dependencies.
Resolve typed references only after projection. This includes nested Action rules, SQL relations, pinned value types,
shared properties, structs, derived link paths and Interface contracts. Descriptions, property names and requested
names alone do not add labels. An external provider name is part of its Function or Action.
When a matching data source exists, include its label too. Omit the label for unresolved ontology references.
The filtered HTTP definition caches the label and the response together. It warns once per unlabelled cache entry.
An empty catalogue or evaluation set can still name the ontology. SQL read evidence includes the ontology and every named relation, even when rows are denied.

A masked property can keep its name and have a null value. Its name alone does not raise the label.
This applies to object reads, SQL columns, plans and error suggestions. A hidden property and an unknown one can both appear in a time series error that echoes the input.
Request metadata leaves the admission decision for a model running inside Foundry unchanged.

The [gateway's measuredServices and measuredTools sets](../apps/gateway/host.ts) list the exact operations.
The same service list covers HTTP and the corresponding `ontology_*` MCP tools.

- `ocpm_mine` can report type and link names during validation before reading the corresponding definitions.
- Raw definitions and full administrative discovery can return unprojected metadata.
- `list_resources` and `resource_lineage` include catalogue definitions without recording all their classifications.
- Cached introspection (`installed_solution_views`, `list_pipelines`, `machinery_processes`, `machinery_reviews`)
  can return a stored response without the original observations.
- Task and action receipts, workflow and scenario history, staged jobs and other administrative records
  can replay earlier work without a complete classification of its reads.
- Extension tools, MCP writes and other operations outside the measured sets have no request-wide read guarantee.
  Keep new operations unlabelled until all their read paths and cached returns carry observations.

The contract covers tool results and service reads. HTTP writes, transport failures and stream notifications are outside it.
