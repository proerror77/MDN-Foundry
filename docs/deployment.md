# Foundry distribution and MDN Apollo control plane

The deployment controller (`deploy.mjs`), multi-customer Fleet Registry (`fleet.mjs`), signed spoke telemetry (`fleet-report.mjs`), and VM/Kubernetes rollout adapters have been extracted to the standalone control-plane repository:

- **[MDN Apollo (`proerror77/MDN-Apollo`)](https://github.com/proerror77/MDN-Apollo)**
- Cross-repository contracts (`release.json`, `mdn-fleet-report-v1`, site adapter CLI, release channels, and recalls): [`docs/contracts.md`](https://github.com/proerror77/MDN-Apollo/blob/main/docs/contracts.md)

Starting with **MDN Foundry `0.12.0`**, `@mdn-foundry/engine` packages only the data-plane runtime, Operate Workbench, SDK, and native executor sources. Across the three-repository MDN Platform — **[MDN-Foundry](https://github.com/proerror77/MDN-Foundry)** (data-plane engine & workbench), **[MDN-Apollo](https://github.com/proerror77/MDN-Apollo)** (fleet control plane), and **[MDN-Agents](https://github.com/proerror77/MDN-Agents)** (governed AIP / Agent runtime) — independent business Solution repositories such as `Forge`, [monday-foundry-solution](https://github.com/proerror77/monday-foundry-solution), and [EIGOS](https://github.com/proerror77/eigos) pin verified releases by digest so operator control-plane code never enters runtime containers or customer VM bundles. As of **`v0.17.1`**, first-class upstream `FOUNDRY_*` / `MDN_FOUNDRY_*` / `EIGOS_*` environment compatibility and native `foundry_*` / `eigos_*` PostgreSQL schemas let Solutions consume Foundry directly with zero out-of-tree engine patches.

## Foundry distribution

Successful `main` pushes retain the exact three verified packs and their manifest as the `foundry-release-packs` workflow artifact:

- `mdn-foundry-engine-<version>.tgz`
- `mdn-foundry-sdk-<version>.tgz`
- `mdn-foundry-native-src-<version>.tar.gz`
- `manifest.json`

To distribute a new platform version, bump the Engine and SDK package versions together and use a fresh version tag on that tested `main` commit. Release operators can then dispatch **Publish verified Foundry release** on `main` with its push run ID and tag. Configure required reviewers on the `foundry-release` GitHub Environment and enable repository release immutability before relying on server-enforced approval or retention. The workflow checks the tag, source, workflow provenance, artifact set and each digest before creating the GitHub Release. Application environments continue to adopt releases explicitly.
