# Foundry Ballista staged integration · Item 150

This disposable integration runs the server-reviewed `order-ids-with-at-least-three-units-v1` filter. It projects the authorized Order IDs and the nullable integer `units` field from the PostgreSQL owner projection, filters `units >= 3`, and returns IDs in ascending binary order. Foundry binds the plan digest to the accepted table job and verifies the published Parquet manifest, database storage identity, scope, provenance, exact schema and partition bytes. The adapter passes verified byte copies to a private, read-only executor mount.

The fixture records a separate PostgreSQL reference query and matches its MVCC snapshot digest to the exported cut. It edits the source after export and checks that the live answer has changed. Foundry claims the existing attempt lease before the native scheduler call. The bridge checks the scheduler's terminal job, Flight partition ID, shape, row count and order. It encodes that complete Flight partition as Parquet and hands it to `QueryResultService`, whose PostgreSQL publication uses the original attempt fence. The integration reads the saved result through `readPages` with a two-row limit and checks every ID and position against the PostgreSQL reference.

## Replay

From the repository root, use Node 22, npm, a Rust toolchain for the locked kernel build, Bash, curl, shasum and local Docker with Linux/amd64 support.

```sh
npm ci
npm run check
tests/integration/ballista-staged/replay.sh "/absolute/path/to/new-evidence-directory"
```

Give the script a new directory outside the checkout. It starts synthetic PostgreSQL on loopback and runs one Ballista scheduler, three executors and the CLI bridge on a private Docker network with zero published ports. The scheduler and executor image digests reuse Item 144. The harness verifies the upstream protobuf files against their SHA-256 values and builds the Foundry snapshot binary from the committed lockfile. Runtime version and network readback are included in the evidence.

| Pin | Version or commit |
| --- | --- |
| Foundry snapshot dependency (#96) | `5ee3581e31232736655fe2995bd5511cdf770b0c` |
| Foundry result dependency (#95) | `465858d41418757153dd75f7241bd0f8a983aecb` |
| Ballista release source | `40a6197aa10cc899f540b6160a6a8b46aff745a7` |
| DataFusion v56 wire schema source | `7e7ae72a820e2bf87da1205b96639fba334ed2f7` |
| Scheduler OCI digest | `sha256:1e77b7a494f20f8f2ddfae469b9dd03076487c922fe9048c3a4a65008028420a` |
| Executor OCI digest | `sha256:d18f72d1bc3db301eeb9a69140f2dd28282a48e5bbcce8ad6235c3a4cc6b4e3e` |

The gRPC bridge uses generated v56 bindings. The plan serializer is DataFusion Python 55.0.0, confined to the fixture. It serializes the fixed filter, round-trips the bytes through the v56 logical-plan schema, checks for unknown fields and sends the compatible logical plan through native `CreateUpdateSession` and `ExecuteQuery`. The test verifies execution via `GetJobStatus` and native Arrow Flight `DoGet`.

## Evidence to inspect

| File | Verification |
| --- | --- |
| `integration.tap` | Snapshot hashes and PostgreSQL cut, plan and upstream job receipt, native statuses, Flight readback, and published Foundry result. Eight authorized input rows in eight snapshot shards produce five ordered IDs on three pages, sized `[2, 2, 1]`. The ordered result and the PostgreSQL reference both hash to `d59681c955dc81f0312373a858a28ee377ffbb36c1fe33ad29b1f160874b8b00`. |
| `task-activity.tsv` | Task completion lines for the exact verified result job from all three executor logs. The global sort publishes one final partition. |
| `integration.tap` | Unsupported plans and snapshots, mismatched scope and provenance, altered input, unauthorized and revoked reads, partial output, cancellation during result staging, and lease expiry during the Flight handoff. |
| `integration.tap` | The scheduler reports `Cancelled` while all executor processes are still paused. The attempt remains outstanding with no replacement, result or measured usage. A separate scheduler restart returns no job status before or after its cancel acknowledgement and preserves the same guarantees. |
| `dependencies-snapshot.tap`, `dependencies-runtime.tap` | The upstream Query Input Snapshot, Query Execution and Query Result suites on the same disposable PostgreSQL. Query Execution and Query Result use a disposable Node container to share PostgreSQL's clock for millisecond deadline assertions. |
| `head.txt`, `worktree.txt`, `protos.txt`, `ready.json`, `runtime.txt`, `cleanup.txt` | Exact checkout, protobuf checksums, installed image and version evidence, and label-scoped removal of disposable containers, the network, local fixture images and temporary inputs and results. |

The adapter is internal. The consumer has to use the same adapter instance to observe its receipt. Production packaging needs a maintained native v56 transport, durable storage for upstream receipt reconciliation across process restarts and a trusted check for physical stop before settling failed or cancelled attempts. The fixture caps inbound copies at 1,000 rows, 32 files and 2 MiB, and guards publication with the existing lease and result limits. The per-process Docker caps are local fixture limits. Agent budget enforcement and cluster-wide budget accounting are outside the integration.

## Restack

The integration branch merges #95 into the exact #96 tip. Review the adapter and harness commits after that merge commit to review P5 independently. When #95 and #96 and their prerequisites land, fetch `origin/main`, create a fresh branch from it, and cherry-pick the P5 commits after the merge commit in order. Rerun the replay and required checks on the new head before retargeting or replacing the draft. The dependency commits have their own PRs.
