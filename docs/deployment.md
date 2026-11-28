# Environment promotion and EIGOS VM rollout

Run the controller with Node 22.22.3 on one trusted release host. Keep its SQLite database and target lock files on local durable storage. Back up the database with SQLite backup tooling. Use separate configurations and deployment accounts for independent customers. Only release operators may write the database, configuration, adapters, archives or SSH configuration. The caller must obtain the expected SHA-256 via the trusted build channel. The digest covers the whole archive including the installer. An approved plan references a specific archive, destination, controller configuration and previous deployment.

Copy deployment/config.example.json for the installation. Provision three SSH aliases pointing at separate hosts with pinned host keys. On each EIGOS VM install deployment/eigos-rollout as root-owned /usr/local/sbin/eigos-rollout. The SSH identity needs sudo access to that command. Set /etc/eigos/deployment-target to the host's unique alias. Provision the existing EIGOS systemd units, Linux account, isolated database and runtime configuration per the solution's installed-engine guide. Use /etc/eigos/administration.env for the installation command and /etc/eigos/installation.env for runtime verification. Both must identify the same instance and database. Use root-only permissions for environment files. Keep /opt/eigos root-owned. The helper uses /var/lib/eigos and /usr/bin/node. Provide npm and the locked dependency cache or configured registry.

Provision three root-owned site hooks under /etc/eigos. Each takes the candidate archive digest and exits nonzero to block progress. before-upgrade fences incoming work and checks maintenance readiness. backup saves the database and installation receipt together after services stop. health-check probes readiness of all roles and verifies the application can serve a read-only request. Configure the site ingress to admit traffic only after readiness. Database and provider reconciliation procedures remain specific to the installation.

From Foundry source or the packaged engine use:

```sh
node deployment/deploy.mjs plan config.json dev /registry/eigos-vm-linux-x64.tar.gz "$SHA256"
node deployment/deploy.mjs apply config.json "$PLAN_ID"
node deployment/deploy.mjs events config.json "$PLAN_ID"
node deployment/deploy.mjs history config.json
```

Repeat plan and apply for staging, then production, supplying the same archive digest. Treat apply as the operator's approval. Sites requiring independent approval should gate that command using their release environment permissions. Promotion checks the last verified upstream deployment. A verified receipt records the target, archive digest and the full solution installation receipt including its active publication, projection, bindings and database identity. History is deployment evidence recorded at verification time. Live fleet monitoring and automated ingress management are separate concerns.

If apply fails or the controller restarts, inspect the target. The controller keeps that target blocked. Use **verify CONFIG PLAN_ID** after the intended release is healthy. It inspects the deployed path, services, readiness and runtime receipt without rerunning installation. If a migration needs recovery, keep writers fenced, reconcile provider effects, restore a consistent database, state and code, and restart the previous roles. Use **recover CONFIG PLAN_ID** to verify the previous successful deployment before issuing a fresh plan. A failed first installation has no previous receipt and requires finishing or repairing the intended installation before verify. Never delete the journal to retry a migration.

Adapters run as separate executables with arguments operation, target, digest and absolute archive path. Apply must verify artifact bytes at the destination, serialize mutations and return JSON with target, digest and installation.release. Verify inspects the live installation and returns the same format. Recovery also compares instance, storage, release, projection, bindings and runtime. Adapter stdout is reserved for this JSON. Send diagnostics to stderr and keep secrets out of receipts.

## Foundry distribution

Successful main pushes retain the exact three verified packs and their manifest as the foundry-release-packs workflow artifact. To distribute a new platform version, bump the Engine and SDK package versions together and use a fresh version tag on that tested main commit. Release operators can then dispatch Publish verified Foundry release on main with its push run ID and tag. Configure required reviewers on the foundry-release GitHub Environment and enable repository release immutability before relying on server-enforced approval or retention. The workflow checks the tag, source, workflow provenance, artifact set and each digest before creating the GitHub Release. Use a fresh version for the first managed release because consumers already pin historical 0.2.0 bytes. Application environments continue to adopt releases explicitly.
