# Foundry Ballista durable dispatch and verified fixture stop

This disposable integration runs the server-reviewed `order-ids-with-at-least-three-units-v1` filter. It projects the authorized Order IDs and the nullable integer `units` field from the PostgreSQL owner projection, filters `units >= 3`, and returns IDs in ascending binary order. Foundry binds the plan digest to the accepted table job and verifies the published Parquet manifest, database storage identity, scope, provenance, exact schema and partition bytes. The adapter passes verified byte copies to a private, read-only executor mount.

The fixture records a separate PostgreSQL reference query and matches its MVCC snapshot digest to the exported cut. It edits the source after export and checks that the live answer has changed. Foundry commits the attempt lease and dispatch decision in the same PostgreSQL transaction before the native scheduler call. The bridge checks the scheduler's terminal job, Flight partition ID, shape, row count and order. It encodes that complete Flight partition as Parquet and hands it to `QueryResultService`, whose PostgreSQL publication uses the original attempt fence. The integration reads the saved result through `readPages` with a two-row limit and checks every ID and position against the PostgreSQL reference.

## Durable dispatch

The internal dispatch row binds the configured scheduler identity and a digest of the accepted plan and snapshot to the exact Foundry attempt ID and generation. The foreign key to the attempt and job binds installation, tenant, ontology, actor and data owner. Only the caller that commits the decision receives single-use send authority. A fresh process can read and reconcile the row without receiving that authority.

The fixture starts a producer Node process, waits for it to exit, then starts a separate observer Node process that opens its own PostgreSQL pool. The observer has only the Foundry job ID and fixture configuration. It reads the original native ID and fence from PostgreSQL, verifies the native result and publishes through the existing Foundry result service. The parent reads the pages independently. Both process and PostgreSQL backend IDs appear in the replay evidence.

An unacknowledged decision can mean the process stopped before sending or the scheduler accepted the query and the reply was lost. In either case that attempt stays open with null usage and no automatic retry. An ID can attach to its original active attempt even after cancellation or read revocation. Observation and cancellation reconciliation run under a server-bound capability that resolves ownership from storage. Scoped reads and publication still require current authorization. A cancel acknowledgement or native status is recorded as an observation and does not certify physical stop.

## Replay

From the repository root, use Node 22, npm, a Rust toolchain for the locked kernel build, Bash, curl, shasum and local Docker with Linux/amd64 support.

```sh
npm ci
npm run check
tests/integration/ballista-staged/replay.sh "/absolute/path/to/new-evidence-directory"
```

Give the script a new directory outside the checkout. It starts synthetic PostgreSQL on loopback. Ballista runs on private Docker networks with zero published ports. The main fixture uses a scheduler and three executors. Item 152 launches a separate scheduler, executor and bridge for one job after the main fixture checks. The scheduler and executor image digests reuse Item 144. The harness verifies the upstream protobuf files against their SHA-256 values and builds the Foundry snapshot binary from the committed lockfile. Runtime version and network readback are included in the evidence.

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
| `integration.tap` | The scheduler reports `Cancelled` while all executor processes are still paused. The attempt remains outstanding with no replacement, result or measured usage. A scheduler restart preserves the same container ID, image, endpoint address and version while changing the scheduler launch identity. The old job is missing before and after the replacement process acknowledges cancellation. PostgreSQL readback shows the original attempt remains pending after lease expiry. |
| `integration.tap` | The isolated supervisor binds the native job ID to the original single-use dispatch. Docker exit and network membership readback and a separate PostgreSQL connection verify one cancelled attempt, no published result and null usage. |
| `integration.tap` | Lost acknowledgement after real native execution, late acknowledgement during cancellation and read revocation, wrong scheduler identity, and cross-tenant access denial. |
| `dependencies-runtime.tap` | Independent PostgreSQL pools racing to claim one dispatch, duplicate and malformed native IDs, idempotent observations, cancellation before send, and a stale receipt after a synthetic trusted settlement and replacement. |
| `dependencies-snapshot.tap`, `dependencies-runtime.tap` | The upstream Query Input Snapshot, Query Execution and Query Result suites on the same disposable PostgreSQL. Query Execution and Query Result use a disposable Node container to share PostgreSQL's clock for millisecond deadline assertions. |
| `head.txt`, `worktree.txt`, `protos.txt`, `ready.json`, `runtime.txt`, `cleanup.txt` | Exact checkout, protobuf checksums, installed image and version evidence, and label-scoped removal of disposable containers, the network, local fixture images and temporary inputs and results. |

## Verified stop in the local single-job pool · Item 152

The configured scheduler slot identifies where Foundry routes requests. The fixture records actual scheduler and executor launches using immutable container ID, image ID, process PID and start time from the local Docker daemon. Its separate host-side supervisor uses a fresh internal network and read-only input directory. It admits one native submission for the committed Foundry attempt, allows one registered worker, disables restart and task/stage retries, and holds that worker paused during admission and cancellation. The supervisor closes the bridge, verifies the scheduler has exited, then stops the executor.

The supervisor verifies Docker wait and inspect results for the exact launch of every member and checks the retained network history from creation for any additional attachment. The integration process independently reads the exit state again and settles the original fence through the existing server-side attempt capability. Replaying the identical stop receipt is idempotent. Wrong launch, wrong attempt, partial or missing evidence, an extra pool member, and conflicting replay are rejected. PostgreSQL readback confirms cancellation with no replacement attempt or result and with usage still null.

The stop capability belongs to the explicit local replay and trusts the local Docker daemon and developer account. There is no Docker socket mount. Loss of the supervisor's launch record or incomplete Docker history leaves insufficient evidence for settlement. The shared-pool restart case models that gap. Native v56 exposes job IDs, status and cancel acknowledgements but lacks a durable authenticated scheduler incarnation bound to each job receipt, complete executor/task-attempt membership across scheduler replacement, and independent confirmation that the original processes can no longer execute or accept reassignments. The configured slot, version, endpoint address and lease do not supply those contracts.

The existing internal transport still needs a maintained native v56 implementation for any production packaging. The fixture caps inbound copies at 1,000 rows, 32 files and 2 MiB, and guards publication with the existing lease and result limits. Its Docker limits apply per process.

## Restack

Item 152 is stacked on Item 151 (#98) at `ce6319d7fdb6895b2ff1ff1b5bb8200e9e39ebd9`. After #98 lands, restack this fixture change and rerun the replay and required checks.
