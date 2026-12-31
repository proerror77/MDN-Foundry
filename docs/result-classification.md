# Classification of gateway reads

MCP `tools/call` places the label in `result._meta["mdn.foundry/classification"]`.
HTTP reads under `/ontology/services/*` and `/api/v2/ontologies/:ontology/sql/query` send the same JSON in `mdn-classification`.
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
An empty catalogue or evaluation set can still name its ontology. The publication identity contributes the ontology classification.
When an object snapshot or interface projection returns a field name with a null value, the name contributes its classification.
This applies to current and historical reads and to the model egress check.
A time series error echoes the supplied field name. A hidden field and an unknown field return the same error and label.

SQL read evidence names the ontology and each requested object type, interface and link. These definitions contribute to the label even for counts, empty results and failures after parsing.

SQL can mask a cell with NULL while still showing its column name. A name in the returned columns, an explanation plan or a kernel error contributes the column classification. This also applies to SQL Functions and the model egress check. A hidden column that is absent from the answer contributes no label just because it exists.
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
