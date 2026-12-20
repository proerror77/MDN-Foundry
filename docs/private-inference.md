# Offline classifier registry

The internal engine module `packages/runtime/private-inference.js` supports the bounded CPU classifier format shared with the local Agents process. A trusted host calls the module after selecting an authenticated owner and application. Keep the absolute SQLite path inside an owner-only data directory outside the bundle. Protect the database and its backups with the same policy as prediction outputs. A registry file is the local authority for activation and revocation. Never switch to an empty registry to recover a rejected grant.

## Installation

1. Build the engine with `npm run build`. Obtain the release and grants from independent trusted sources. Apollo verifies the release signature, engine bytes and node capacity. Foundry checks exact file bytes and their consistency with the approved lineage. The host must compare the registered release digest to the signed target before activation.
2. Pass `registerBundle({registryPath,orgId,appId,directory,engineDigest,authorizations})` the expected local engine digest and one grant per adapter. Each grant includes `orgId,appId,task,baseDigest,adapterDigest,datasetDigest,evaluationDigest,authorizationId,active:true` and optionally `expiresAt` in UTC. Never use a manifest as proof of consent. The host owns the dataset and evaluation snapshots and their approval. The registry compares their identifiers without reading the samples. New grants are required for changed tokenizer, engine or model bindings.
3. Use `publishBundleArtifact({registryPath,orgId,appId,releaseDigest,registry,access,model})` to project the manifest as an immutable weights bundle into Foundry's PostgreSQL model catalog. The owner must match the caller and the application must equal the published ontology ID. Standard artifact access and classification checks apply. This identity-bound catalog record is an audit reference. Offline authorization remains local and publication is independent of activation.
4. Call `activateBundle({registryPath,orgId,appId,releaseDigest,expectedActiveDigest})` after verified installation. Use null for the initial expected digest, then the currently active digest for upgrades and rollbacks. Activation uses a transactional compare-and-swap. If the expected digest changes, reconcile actual service state before retrying.

## Serving and withdrawal

Use the same three scope fields with `resolveAdapter({ ...scope, task })` before every dispatch. Only the trusted host may select tasks. Check the returned worker ID and task against the request before calling `recordInference({ ...scope, response })`. Release, base, adapter and output vocabulary are verified against the active binding. Optional classifier scores must agree with the label. The worker process and its channel must be trusted. No prompt text is stored.

Call `revokeAuthorization({ ...scope, authorizationId })` on every affected node. Withdrawal is permanent in that scope and blocks the whole bundle, including subsequent result acceptance. Historical receipts remain accessible to the trusted host with `readInference({ ...scope, id })`. A replacement bundle needs valid grants and explicit activation. Remote revocations must be delivered to the local host. A disconnected node cannot observe an undelivered revocation, so use expiring grants where immediate connectivity is unavailable.

## Verification

Run `node scripts/test.mjs --suite=129` with a disposable PostgreSQL 17 instance. Coverage includes grant and scope mismatches, model shapes, file digests, grant mutation, publication and readback, stale upgrades, rollback, receipt conflicts and withdrawal. The classifier limits are 32 MiB total referenced files, 256 adapters, 4096 input features, 1024 classes and rank 256.
