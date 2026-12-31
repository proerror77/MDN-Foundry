# Foundry distribution and MDN Apollo control plane

The deployment controller (`deploy.mjs`), multi-customer Fleet Registry (`fleet.mjs`), signed spoke telemetry (`fleet-report.mjs`), and VM/Kubernetes rollout adapters have been extracted to the standalone control-plane repository:

- **[MDN Apollo (`proerror77/MDN-Apollo`)](https://github.com/proerror77/MDN-Apollo)**
- Cross-repository contracts (`release.json`, `mdn-fleet-report-v1`, site adapter CLI, release channels, and recalls): [`docs/contracts.md`](https://github.com/proerror77/MDN-Apollo/blob/main/docs/contracts.md)

Starting with **MDN Foundry `0.12.0`**, `@mdn-foundry/engine` packages only the data-plane runtime, Operate Workbench, SDK, and native executor sources. Across the three-repository MDN Platform — **[MDN-Foundry](https://github.com/proerror77/MDN-Foundry)** (data-plane engine & workbench), **[MDN-Apollo](https://github.com/proerror77/MDN-Apollo)** (fleet control plane), and **[MDN-Agents](https://github.com/proerror77/MDN-Agents)** (governed AIP / Agent runtime) — independent business Solution repositories such as `Forge`, [monday-foundry-solution](https://github.com/proerror77/monday-foundry-solution), and [EIGOS](https://github.com/proerror77/eigos) pin verified releases by digest so operator control-plane code never enters runtime containers or customer VM bundles. As of **`v0.17.1`**, first-class upstream `FOUNDRY_*` / `MDN_FOUNDRY_*` / `EIGOS_*` environment compatibility and native `foundry_*` / `eigos_*` PostgreSQL schemas let Solutions consume Foundry directly with zero out-of-tree engine patches.

## Release note for AI FDE sessions

Upgrade MDN-Agents with [session creators in PR 206](https://github.com/proerror77/MDN-Agents/pull/206) before this Foundry release. Configure trusted ingress for the subject header. The Workbench proxy sends the signed-in subject on each session request and checks the creator stored by Agents. A new sign-in is required for sessions without a verified subject. Operators can only read their own sessions. Explicit Workbench reviewers can also list and read other sessions and their events when Agents permits it. Only a matching creator can send messages. Sessions without a stored creator cannot receive messages. Evolve continues to use the existing Foundry owner for team membership.

To roll back, revert the proxy before reverting Agents. The older proxy can lose access to a session after a restart.

## Foundry distribution

Raise the patch version for every release sent to the Apollo Hub. Build metadata does not change SemVer precedence.

Successful `main` pushes retain the exact three verified packs and their manifest as the `foundry-release-packs` workflow artifact:

- `mdn-foundry-engine-<version>.tgz`
- `mdn-foundry-sdk-<version>.tgz`
- `mdn-foundry-native-src-<version>.tar.gz`
- `manifest.json`

To distribute a new platform version, bump the Engine and SDK package versions together and use a fresh version tag on that tested `main` commit. Release operators can then dispatch **Publish verified Foundry release** on `main` with its push run ID and tag. Configure required reviewers on the `foundry-release` GitHub Environment and enable repository release immutability before relying on server-enforced approval or retention. The workflow checks the tag, source, workflow provenance, artifact set and each digest before creating the GitHub Release. Application environments continue to adopt releases explicitly.

## Delegated MCP requests

See [Run MCP calls for a person](on-behalf-of.md) for optional MDN-Agents setup, key rotation, access limits and rollback.

See [Start an agent run from a process rule](process-rule-agent-runs.md) for the dedicated starter role, target limits, delivery history and rollback order.

## Service client read limits

Run the installation storage upgrade before starting the new runtime. Both online and maintenance upgrades support client clearances.
Use the verified token's `client_id` or `azp` with the installation admin command.

```sh
manage-installation client-clearance set reporting '{"sensitivity":"INTERNAL","compartments":["Finance"]}'
manage-installation client-clearance show reporting
manage-installation client-clearance remove reporting
```

A client without a row keeps its existing access. Object views keep the column names that an uncapped caller can see in the definition. Property permissions still protect the values.
A cap can only narrow access. Compartment order and repeated names have no effect.
Model and client limits use the lower sensitivity and the compartments they share.
For limited clients, `list_resources` and `resource_lineage` use the definitions visible through `describe_ontology`.
This filters definition names, property counts and lineage references. It does not classify user-supplied names of saved sets or rules.
Raw definitions, branch bodies, proposal differences and package exports must be safe to return in full. A cap that excludes a required label blocks the entire response. Package checks cover the selected resources and their dependencies.
Two kinds of operational metadata have no stored classification. `effect_status` can include an Action name and error text. Process notifications can include an object type, ID and message written by the author. Keep these operations out of a limited client’s profile when this metadata is sensitive.
Changes apply on the next permission refresh, including when a worker resumes saved work.
Older records without a client identity cannot be attributed retroactively. Re-save those rules and schedules under the intended client.

The policy digest in a saved object requirement stays compatible with 0.20.3. New engines record the authoring cap separately. They reject a saved read if the current cap is stricter or the previous read had no cap. Cache keys and saved query snapshots include the cap. Recreate a query snapshot after a change of visibility.

Version 0.20.3 can complete queued effects and read saved task results. It ignores the cap and does not record the client on new work. Before a rollback, pause capped clients and drain their queues on the new workers if the cap must remain in force. Retain the additive columns. Re-save rules and schedules created by the previous engine after upgrading again.

## Accepting a local Query Kernel with Object Set bounds

Use this gate for a candidate that includes the `setBounds` contract and its
[frontier tests](../tests/e2e/kernel-frontiers.test.ts) from #91. A release
manifest covers native **source**. The separate Query kernel workflow tests
a debug build. Neither verifies which executable a Solution stages.

### Build and identify the candidate

Run in Bash in an isolated checkout of the approved commit. Supply its full
`SOURCE` SHA, numeric `VERSION` (without v), and absolute `PACKS` directory
from the verified main run. Supply the hex `MANIFEST_SHA256` from the trusted
release record. Use the target platform's toolchain.

```bash
set -euo pipefail
if [[ -n "${NODE_OPTIONS:-}" ]]; then echo 'Unset NODE_OPTIONS for acceptance' >&2; exit 1; fi
test "$(git rev-parse HEAD)" = "${SOURCE:?}"
test -z "$(git status --porcelain)"
test "$(node -p "require('./package.json').version")" = "${VERSION:?}"
test "$(shasum -a 256 "${PACKS:?}/manifest.json" | cut -d ' ' -f1)" = "${MANIFEST_SHA256:?}"
node scripts/verify-release-packs.mjs "$PACKS" "$VERSION" "$SOURCE"
work=$(mktemp -d)
mkdir "$work/native" "$work/expected"
tar -xzf "$PACKS/mdn-foundry-native-src-$VERSION.tar.gz" -C "$work/native"
git archive "$SOURCE" kernel | tar -xf - -C "$work/expected"
diff -r "$work/expected/kernel" "$work/native/kernel"
rustc -Vv
cargo -V
git rev-parse "$SOURCE:kernel"
shasum -a 256 "$work/native/kernel/Cargo.lock"
cargo build --locked --release --manifest-path "$work/native/kernel/Cargo.toml" \
  --target-dir "$work/target" --bin eigos-kernel
built="$work/target/release/eigos-kernel"
shasum -a 256 "$built"
```

Retain this output with the source SHA, platform, build flags and pack digests.
Keep the whole workspace including `kernel/crates/eigos-kernel-core`.
Use a separate target directory for each archived source tree. With preserved
archive timestamps a shared target can reuse the previous executable even
when the Rust sources changed. `--locked` only constrains dependency resolution.
The lock alone cannot identify the build. For example, v0.20.2 and #91
(`28da7e19`) share a Cargo.lock but differ in query handling.

### Verify staged bytes and routing

Use the effective absolute `KERNEL_BIN` as `STAGED` and its approved canonical
destination as `EXPECTED_PATH`. Resolve each setting in order of precedence
`FOUNDRY_ > MDN_FOUNDRY_ > EIGOS_`. Confirm `KERNEL=route` for routed reads
(`off` is the default, `shadow` answers from PostgreSQL). A nonempty
`KERNEL_URL` selects a service ahead of the binary. In that case require
separate verification of the service artifact and routed requests at that
endpoint. The fixture below starts its own local kernel.

Use Node 22.22.3 and a disposable PostgreSQL 17 fixture as in
[Query kernel CI](../.github/workflows/kernel.yml). Set `EIGOS_TEST_DATABASE_URL`
only to that fixture on 127.0.0.1 with password `synthetic-only`. Run the
blocks in order in one Bash script so `built` and `work` come from this build.
Leave `NODE_OPTIONS` unset. Node can filter out subtests without counting them
as skipped. Compare the actual TAP success lines with the complete expected
list for this Node version. Review any change to the list against the tests.

```bash
set -euo pipefail
if [[ -n "${NODE_OPTIONS:-}" ]]; then echo 'Unset NODE_OPTIONS for acceptance' >&2; exit 1; fi
npm ci --no-audit --no-fund
[[ "${STAGED:?}" = /* ]]
test -x "$STAGED"
test "$(realpath "$STAGED")" = "${EXPECTED_PATH:?}"
shasum -a 256 "$STAGED"
cmp "$built" "$STAGED"
export EIGOS_KERNEL_BIN="$STAGED"
: "${EIGOS_TEST_DATABASE_URL:?}"
node --import tsx --test --test-reporter=tap tests/e2e/kernel-frontiers.test.ts \
  | tee "$work/frontiers.tap"
grep -E '^[[:space:]]*ok [0-9]+ - |^# (tests|pass|fail|cancelled|skipped|todo) ' \
  "$work/frontiers.tap" > "$work/results.txt"
diff -u - "$work/results.txt" <<'EXPECTED'
    ok 1 - linked aggregates record exactly the optional target field reads made by the reference
ok 1 - bounded traversals, intersections and directional differences match the reference for an installed Ontology
    ok 1 - scan of 9999 members returns equivalent pages and stable continuations
    ok 2 - scan of 10000 members returns equivalent pages and stable continuations
    ok 3 - 10,001 complete scan members fail even on a two-item page
    ok 4 - an oversized intermediate result fails before a later reduction
    ok 5 - the authorized pre-filter candidates have their own limit
    ok 6 - stored reductions preserve their full input and bound groups separately
    ok 7 - empty organization hop scope preserves seed and intermediate limits for evaluate and aggregate
    ok 8 - tenant and row filters precede any visible member or frontier limit
ok 2 - Object Set page limits count visible members and each selected frontier
# tests 11
# pass 11
# fail 0
# cancelled 0
# skipped 0
# todo 0
EXPECTED
```

Require Rust cursors on both pages at 9,999 and 10,000 visible members.
At 10,001 even a two-item complete scan must decline in Rust and report
`LIMIT_EXCEEDED` through the reference. Check intermediate frontiers and
authorized candidates before reduction. Stored aggregation can count all
10,001 rows in one group but must reject 10,001 groups.

**Negative control.** In the same isolated candidate checkout, repeat the
test with a known pre-#91 binary built from v0.20.2. First confirm `cmp`
rejects it. Then run the test directly to check the independent route signal.

```bash
set -euo pipefail
if [[ -n "${NODE_OPTIONS:-}" ]]; then echo 'Unset NODE_OPTIONS for acceptance' >&2; exit 1; fi
test -x "${OLD_BIN:?}"
if cmp -s "$built" "$OLD_BIN"; then exit 1; else test "$?" -eq 1; fi
if EIGOS_KERNEL_BIN="$OLD_BIN" node --import tsx --test --test-reporter=tap \
  tests/e2e/kernel-frontiers.test.ts >"$work/old.tap" 2>&1; then exit 1; fi
grep -F 'first page came from the Rust kernel' "$work/old.tap"
```

The old request decoder rejects `setBounds` with HTTP 422. PostgreSQL can
still return correct pages, so a healthy endpoint or correct totals alone
cannot establish routing. An unset binary can also skip the suite.

**Rollback.** On any mismatch stop promotion. Keep the previous verified
Engine, executable, hashes and effective routing configuration together.
For an authorized rollback restore that pair and configuration, recheck
the resolved path and digest, then rerun its matching smoke tests and
independently confirm actual route use. Restart pagination from page one
when a kernel cursor expires. Record any approved PostgreSQL-only fallback
as degraded operation until routed acceptance passes.

### Scope an Agents budget ledger to one Compute Registry

Use this mode on shared Foundry processes without a global Agents budget ledger.
Configure the same values on the gateway and each worker before startup.
Set the following variables through the deployment secret manager.

| Variable | Required value |
| --- | --- |
| `FOUNDRY_COMPUTE_BUDGET_OWNER` | Exact authenticated owner, such as `org:monday` |
| `FOUNDRY_COMPUTE_BUDGET_ONTOLOGY` | Exact registered Ontology ID, such as `MondayV2` |
| `FOUNDRY_COMPUTE_BUDGET_URL` | Agents service base URL |
| `FOUNDRY_COMPUTE_BUDGET_TENANT_ID` | Dedicated Agents tenant UUID |
| `FOUNDRY_COMPUTE_BUDGET_TOKEN` | Dedicated budget service credential |

Use the same prefix for optional `SUBJECT`, `TIMEOUT_MS`, `LEASE_TTL_SECONDS`,
`ALLOW_PRIVATE_HTTP`, `ALLOWED_PRIVATE_HOSTS` and `ALLOWED_PRIVATE_CIDRS`.
The Agents client applies its existing transport restrictions.
Keep the global `FOUNDRY_AGENTS_BUDGET_URL` and injected ledger unset.
Partial bindings and conflicting global clients fail closed.

Only matching `compute_registry` calls require this ledger and PostgreSQL.
All other routes and scopes retain the existing enforcement setting, including the production default.
The outbox key binds the owner, ontology and tenant to the original logical key.
Late settlement requires a matching persisted handle and the same service scope.
Drain pending reservations before changing the binding or rolling back.
Historical unscoped handles remain outside this binding.
