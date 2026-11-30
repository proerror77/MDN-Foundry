# Foundry distribution and MDN Apollo control plane

The deployment controller (`deploy.mjs`), multi-customer Fleet Registry (`fleet.mjs`), signed spoke telemetry (`fleet-report.mjs`), and VM/Kubernetes rollout adapters have been extracted to the standalone control-plane repository:

- **[MDN Apollo (`proerror77/MDN-Apollo`)](https://github.com/proerror77/MDN-Apollo)**
- Cross-repository contracts (`release.json`, `mdn-fleet-report-v1`, site adapter CLI, release channels, and recalls): [`docs/contracts.md`](https://github.com/proerror77/MDN-Apollo/blob/main/docs/contracts.md)

Starting with **MDN Foundry `0.12.0`**, `@mdn-foundry/engine` packages only the data-plane runtime, Workbench, SDK, and native executor sources. Solutions such as [EIGOS](https://github.com/proerror77/eigos) pin `MDN-Apollo` independently (e.g. `vendor/mdn-apollo/manifest.json`) so operator control-plane code never enters runtime containers or customer VM bundles.

## Foundry distribution

Successful `main` pushes retain the exact three verified packs and their manifest as the `foundry-release-packs` workflow artifact:

- `mdn-foundry-engine-<version>.tgz`
- `mdn-foundry-sdk-<version>.tgz`
- `mdn-foundry-native-src-<version>.tar.gz`
- `manifest.json`

To distribute a new platform version, bump the Engine and SDK package versions together and use a fresh version tag on that tested `main` commit. Release operators can then dispatch **Publish verified Foundry release** on `main` with its push run ID and tag. Configure required reviewers on the `foundry-release` GitHub Environment and enable repository release immutability before relying on server-enforced approval or retention. The workflow checks the tag, source, workflow provenance, artifact set and each digest before creating the GitHub Release. Application environments continue to adopt releases explicitly.
