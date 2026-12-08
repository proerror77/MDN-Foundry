# Commercial Packaging, Offline Licensing & Sealed Solutions (Layers 1–2)

MDN Foundry provides opt-in Layer 1 and Layer 2 on-prem IP protection designed to interoperate seamlessly with Layer 3 (`mdn-license-v1` and `mdn-sealed-bundle-v1`) in MDN Apollo.

All protections are **opt-in and backward-compatible**: local development (`npm run build`, `npm test`) and standard open-source release packs (`npm run pack:release`) remain completely unchanged when commercial licensing environment variables are unset.

---

## Layer 1 — Commercial Stripped Packaging, V8 Bytecode & Node.js SEA

### Build Command

```sh
npm run pack:commercial
# Optional flags:
#   --out-dir <path>            (default: dist/commercial)
#   --mode auto|sea|bytecode    (default: auto)
#   --skip-tar                  (skip .tar.gz archive creation)
```

### What `scripts/pack-commercial.mjs` Produces

1. **Single-Bundle Minification (`esbuild`)**:
   - Bundles the entire Foundry engine (`apps/engine`, `apps/gateway`, `apps/worker`, `apps/indexer`, `packages/runtime`) in memory with `minify: true`, `sourcemap: false`, `legalComments: 'none'`, and `treeShaking: true`.
   - The intermediate CJS bundle is **never written as plaintext `.js`** into the commercial output directory.

2. **Sourceless V8 Bytecode (`.jsc`) + Generic Runner**:
   - Compiles the minified bundle with eager V8 compilation (`--no-lazy`, `--no-flush-bytecode`) into `bin/foundry-engine.jsc` (`MDNJSC01` 16-byte integrity-checked binary header + V8 cached bytecode).
   - Emits a minimal generic bytecode loader (`bin/foundry-engine`) containing zero Foundry source or business logic, so **zero readable `.js` engine source files exist on customer disk**.
   - Note: V8 bytecode is bound to the exact Node.js/V8 ABI used at build time (e.g. Node `22.22.3` in `deploy/Dockerfile.commercial`).

3. **Node.js Single Executable Application (SEA) Artifact**:
   - Generates `sea/foundry-engine.sea.blob` using Node.js built-in `--experimental-sea-config` with `"useCodeCache": true` and `"useSnapshot": false`.
   - When `postject` is present on the host (`FOUNDRY_POSTJECT_BIN`, `node_modules/.bin/postject`, or on `PATH`) and `--mode` is `auto` or `sea`, `pack:commercial` automatically injects `NODE_SEA_BLOB` into a copy of the Node.js binary (`bin/foundry-engine-sea`, ad-hoc signed on macOS) for a single-file native executable.
   - Without `postject`, the build cleanly completes in `v8-bytecode+sea-blob` mode (fully executable via `bin/foundry-engine` + `bin/foundry-engine.jsc`, plus ready-to-inject `sea/foundry-engine.sea.blob`).

4. **Minified & Mangled Ontology Workbench Assets (`workbench/`)**:
   - Minifies and mangles every `apps/ontology-workbench/*.js` file (`esbuild.transform` with `minify: true`, `legalComments: 'none'`, `sourcemap: false`), minifies `workbench.css`, and strips non-placeholder comments from `index.html` while preserving the four runtime template tokens (`<!-- brand -->`, `<!-- solution-style -->`, `<!-- importmap -->`, `<!-- solution-pages -->`).

5. **Hardened Stripped Rust Native Binaries**:
   - Both `kernel/Cargo.toml` (`eigos-kernel`) and `function-host/Cargo.toml` (`eigos-function-host`) enforce hardened release profiles:
     ```toml
     [profile.release]
     strip = true
     lto = "thin"
     panic = "abort"
     ```
   - Commercial packages **never** include `mdn-foundry-native-src-*.tar.gz`, `kernel/`, `function-host/`, or any `*.rs` source files.

6. **Strict Post-Pack Security Audit**:
   - Both the staging tree and the resulting `mdn-foundry-commercial-<version>.tar.gz` tarball are audited and fail the build if any `.d.ts`, `.ts`, `.map`, `.rs`, `Cargo.toml`, `*.test.*`, `*.spec.*`, `tests/`, `docs/`, `README.md`, `mdn-foundry-native-src-*`, or readable `.js`/`.mjs`/`.cjs` file outside `workbench/` is present.

### Hardened Distroless Container (`deploy/Dockerfile.commercial`)

```sh
docker build -f deploy/Dockerfile.commercial -t mdn-foundry-commercial:0.18.0 .
```

- Runtime base: `gcr.io/distroless/nodejs22-debian12:nonroot` (`USER nonroot:nonroot`, UID 65532).
- Contains zero shell (`/bin/sh`), zero `curl`/`wget`/`apt`/`npm`, zero `.ts`/`.d.ts`/`.map`/`.rs` source, and zero readable engine `.js` files.

---

## Layer 2A — Fail-Closed Offline Ed25519 License Gate (`apps/gateway/license-gate.ts`)

100% pure `node:crypto` implementation wire-compatible with MDN Apollo's `mdn-license-v1` schema and `mdn-host-fingerprint-v1` deterministic host fingerprinting.

### Configuration (Opt-In)

When none of `FOUNDRY_LICENSE_REQUIRED`, `FOUNDRY_LICENSE_FILE`, or `FOUNDRY_LICENSE_JSON` are set, the license gate is completely disabled (transparent no-op).

| Environment Variable | Purpose |
| --- | --- |
| `FOUNDRY_LICENSE_REQUIRED` | Set to `1` / `true` to require a valid license at startup (fail-closed refusal on missing/invalid/mismatched license). |
| `FOUNDRY_LICENSE_FILE` | Path to a signed `mdn-license-v1` JSON license file. |
| `FOUNDRY_LICENSE_JSON` | Inline `mdn-license-v1` JSON string (alternative to `FOUNDRY_LICENSE_FILE`). |
| `FOUNDRY_LICENSE_PUBLIC_KEY` | Ed25519 SPKI public key PEM string or file path. |
| `FOUNDRY_LICENSE_KEYRING` | Multi-key keyring JSON string or file path (`{ "keys": { "<keyId>": "<pem>" }, "revokedKeyIds": [...] }`). |
| `FOUNDRY_CLUSTER_UID` | Optional Kubernetes/cluster UID verified against `binding.clusterUid`. |
| `FOUNDRY_LICENSE_EXPECTED_PRODUCT` | Optional expected `product` claim check (e.g. `mdn-foundry`). |
| `FOUNDRY_LICENSE_EXPECTED_CUSTOMER` | Optional expected `customer` claim check. |
| `FOUNDRY_LICENSE_EXPECTED_TENANT_ID` | Optional expected `tenantId` claim check. |
| `FOUNDRY_LICENSE_CLOCK_SKEW_SECONDS` | Optional clock skew tolerance in seconds (default `300`). |
| `FOUNDRY_LICENSE_STRICT_ENTITLEMENTS` | Set to `1` to require explicit `true` for gated modules rather than denying only explicit `false`. |

### Enforcement Semantics

- **Fail-Closed Hard Refusal** (`missing`, `malformed`, `invalid_signature`, `binding_mismatch`, `not_yet_valid`):
  - Refuses gateway startup when `FOUNDRY_LICENSE_REQUIRED=1`.
  - Rejects API requests with HTTP `403` and `{ code: "license_<status>", status, reason }`.
- **Grace Period** (`expiresAt < now <= expiresAt + gracePeriodHours`):
  - Full access preserved with `X-Foundry-License-Status: grace_period` header and warning on `GET /license/status`.
- **Read-Only Degradation** (`expired`, past grace period):
  - Startup remains permitted so **customer data is never held hostage**.
  - Allows `GET`/`HEAD`/`OPTIONS`, read-only `POST /ontology/query`, `POST /api/v2/ontologies/:ontology/sql/query`, and read-only `/ontology/services/:operation` (`write === false`, including `export_package`).
  - Blocks mutating `POST`/`PUT`/`PATCH`/`DELETE` endpoints with HTTP `403` and `{ code: "license_expired_read_only", status: "expired", readOnly: true }`.
- **Module Entitlement Gating**:
  - `entitlements.aiFde === false` -> gates `/workbench/aifde/*` (`403 license_entitlement_denied`).
  - `entitlements.pipelineBuilder === false` -> gates `/ontology/pipeline-uploads` and pipeline registration/execution services.
  - `entitlements.machinery === false` -> gates Machinery analysis/review/watch services.
  - `entitlements.multiOrg === false` -> gates multi-organization mutation services.
  - `entitlements.maxOntologies` -> evaluated via `evaluateEntitlement(result, 'maxOntologies', count)`.
- **Authenticated Status Endpoint (`GET /license/status`)**:
  - Returns safe, non-secret metadata (customer, tenant, edition, expiry, grace countdown, binding state, entitlements, host fingerprint) without exposing private keys or raw signatures.

---

## Layer 2B — In-Memory Sealed Bundles & WASM-First Solutions (`apps/gateway/sealed-bundle.ts`)

100% pure `node:crypto` in-memory unsealer wire-compatible with MDN Apollo's `mdn-sealed-bundle-v1` (`MDNSB1\x00\x01` binary envelope).

### Cryptographic Verification Order (Encrypt-Then-Sign)

1. Parse `MDNSB1\x00\x01` envelope header and validate schema + ciphertext byte length.
2. Verify **Ed25519 publisher signature** over `canonicalJson(header)` BEFORE any key unwrap or decryption.
3. Verify `ciphertextSha256` and optional caller expectations (`expectedCustomer`, `expectedProduct`, `expectedTenantId`, `expectedVersion`).
4. Unwrap the per-bundle 256-bit DEK via **X25519 ephemeral-static ECDH + HKDF-SHA256 + AES-256-GCM** or **explicit 256-bit KEK + HKDF-SHA256 + AES-256-GCM**, zeroizing all intermediate secrets in `finally`.
5. Decrypt payload in memory with **AES-256-GCM** using canonical AAD (`format`, `product`, `version`, `customer`, `tenantId`, `plaintextSha256`) and verify `plaintextSize` + `plaintextSha256`.

### WASM-First Commercial Solution Loading

`sealCommercialSolution` and `unsealCommercialSolution` package and load Ontology definitions (`eigos-ontology-package-v1`) alongside compiled WebAssembly Component binaries (`\0asm`) strictly in memory (`Buffer` / `ReadonlyMap`), **never writing plaintext solution code to disk** and rejecting plaintext JavaScript implementation payloads (`DISALLOWED_PLAINTEXT_JS`).

---

## Honest Threat Boundaries

Layer 1 and Layer 2 significantly raise the cost of casual source inspection, unauthorized redistribution, and accidental tampering in on-prem deployments, while maintaining clean offline operation and zero customer data lock-in. They do **not** claim hardware-impossible security against a root attacker with full memory/kernel introspection on the customer host (for example, dumping decrypted buffers from process RAM or patching the local Node runtime). Combine Layers 1–2 with Layer 3 (per-customer Apollo sealed distribution), WASM-compiled business logic, confidential computing/HSM key custody where required, and contractual licensing.
