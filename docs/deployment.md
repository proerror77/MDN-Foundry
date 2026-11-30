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
node deployment/deploy.mjs status config.json dev
```

Repeat plan and apply for staging, then production, supplying the same archive digest. Treat apply as the operator's approval. Sites requiring independent approval should gate that command using their release environment permissions. Promotion checks the last verified upstream deployment. A verified receipt records the target, archive digest and the full solution installation receipt including its active publication, projection, bindings and database identity. History is deployment evidence recorded at verification time. Live fleet monitoring and automated ingress management are separate concerns.

If apply fails or the controller restarts, inspect the target. The controller keeps that target blocked. Use **verify CONFIG PLAN_ID** after the intended release is healthy. It inspects the deployed path, services, readiness and runtime receipt without rerunning installation. If a migration needs recovery, keep writers fenced, reconcile provider effects, restore a consistent database, state and code, and restart the previous roles. Use **recover CONFIG PLAN_ID** to verify the previous successful deployment before issuing a fresh plan. A failed first installation has no previous receipt and requires finishing or repairing the intended installation before verify. Never delete the journal to retry a migration.

Adapters run as separate executables with arguments operation, target, digest and absolute archive path. Apply must verify artifact bytes at the destination, serialize mutations and return JSON with target, digest and installation.release. Verify inspects the live installation and returns the same format. Recovery also compares instance, storage, release, projection, bindings and runtime. Adapter stdout is reserved for this JSON. Send diagnostics to stderr and keep secrets out of receipts.

## Foundry distribution

Successful main pushes retain the exact three verified packs and their manifest as the foundry-release-packs workflow artifact. To distribute a new platform version, bump the Engine and SDK package versions together and use a fresh version tag on that tested main commit. Release operators can then dispatch Publish verified Foundry release on main with its push run ID and tag. Configure required reviewers on the foundry-release GitHub Environment and enable repository release immutability before relying on server-enforced approval or retention. The workflow checks the tag, source, workflow provenance, artifact set and each digest before creating the GitHub Release. Use a fresh version for the first managed release because consumers already pin historical 0.2.0 bytes. Application environments continue to adopt releases explicitly.

## Kubernetes and ACK

Use deployment/kubernetes/eigos-kubernetes as the controller adapter on a Linux release host with kubectl, helm, flock and Node. This profile uses one runtime pod containing Gateway, Worker and Indexer and a single ReadWriteOnce PVC. The Service exposes port 3000 inside the cluster. Each target names a dedicated kubeconfig context and namespace; label the namespace mdn-foundry-target with that exact target. Provision storage, database, ingress, secret references and Kubernetes RBAC per installation. Reserve this namespace and the Helm release named eigos for this controller. Keep one controller host per target and its configuration outside the reach of deployment workloads.

In CI, wrap the verified VM tarball in a runtime image once. Use the same architecture and compatible Linux libraries as the native build. The Kubernetes Dockerfile takes the tarball as its build context input and requires NODE_IMAGE and ARCHIVE_SHA256 build arguments. Pin the Node base by digest. Publish the resulting image through the operator's trusted registry, then record its full repository@sha256 reference in the shared, write-once image catalog /etc/mdn-deploy/kubernetes/images/ARCHIVE_DIGEST. Promote this immutable image together with the original archive digest. Each target also needs a values.yaml specifying an existing stateClaim, adminSecret and runtimeSecret, plus executable before-upgrade, backup and health-check hooks with the same requirements as the VM profile. The runtime secret and administration secret contain the corresponding EIGOS environment variables. Mount registry credentials via the namespace service account if required.

Apply scales the old workload to zero, waits for pod termination, invokes backup, runs one migration Job, then installs or upgrades the runtime chart. Only the Job consumes the administration secret. Its retry limit is zero. A persistent migration-in-progress directory fences duplicate Job pods. If a migration dies, retain the directory until the database and receipt have been reconciled, then remove it during site recovery. An unresolved Job blocks further reconciliation. Verify checks rollout readiness, replicas, image digests, the archive identity embedded at image build, site readiness and the EIGOS runtime receipt. The same controller plan, promotion, recovery and history commands apply. Site recovery must restore the PVC, database and previous workload together. This profile uses maintenance windows; multi-replica Worker scheduling and zero-downtime schema changes require separate runtime contracts.

## Multi-customer Fleet Registry (Apollo D1)

Keep `deployment/deploy.mjs` scoped to one customer's promotion chain. For multi-customer visibility across isolated installations, generate signed read-only status snapshots on each installation with `deployment/fleet-report.mjs` (`mdn-fleet-report-v1`, Ed25519 signature over canonical JSON) and ingest them into a Hub SQLite registry with `deployment/fleet.mjs`:

```sh
node deployment/fleet.mjs register-installation /var/lib/mdn-fleet/registry.sqlite \
  --installation-id=cust-a-prod --customer=customer-a --stage=production --channel=release \
  --solution=mdn-crm --desired-version=1.1.0 --desired-digest="$SHA256" --public-key=/etc/mdn-fleet/cust-a.pub.pem

node deployment/fleet-report.mjs --installation-id=cust-a-prod --customer=customer-a --stage=production \
  --solution=mdn-crm --solution-version=1.1.0 --archive-digest="$SHA256" \
  --health-status=healthy --sign-key=/etc/eigos/fleet-report.key.pem > report.json

node deployment/fleet.mjs ingest-report /var/lib/mdn-fleet/registry.sqlite --report=report.json
node deployment/fleet.mjs status /var/lib/mdn-fleet/registry.sqlite
node deployment/fleet.mjs pause /var/lib/mdn-fleet/registry.sqlite --installation-id=cust-b-prod --reason="health_check_failed"
node deployment/fleet.mjs check-gate /var/lib/mdn-fleet/registry.sqlite --installation-id=cust-b-prod
```

Each customer installation maintains independent desired versions, channels (`dev`, `rc`, `release`), health observations, blocked reasons, and pause gates. Pausing one installation fails `check-gate` only for that installation without interrupting other customers.
