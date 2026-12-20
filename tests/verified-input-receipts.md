# Verifying unchanged file inputs

The regression in `78-pipeline-payload-retention.test.ts` uses an ephemeral Ed25519 key and a real scheduled capture. The successful path signs a complete CSV collection. The refusal paths cover modified bytes, foreign scope, unsupported ranges, absent input and stale evidence.

## Deployment

1. Apply the online expansion `pipeline-input-verification-v1`. Keep prior checks and thresholds.
2. For each independent deployment set `FOUNDRY_PIPELINE_RECEIPT_DIR` to a dedicated absolute directory and `FOUNDRY_PIPELINE_RECEIPT_PUBLIC_KEY` to its Ed25519 SPKI public key in PEM format. Configure both the scheduler and Data Health evaluator. Existing `MDN_FOUNDRY_` and `EIGOS_` aliases follow normal precedence. Only the upstream collector holds the private key. Use distinct keys per trust domain.
3. After a successful, complete upstream export, atomically replace `<scheduleId>.json` in that directory before the next scheduled capture. Keep the evidence of source, coverage and actual collection time. Never generate a receipt from a file read, mtime, missing upstream page, cached fallback, a partial or filtered range, or an error converted to zero rows. For zero rows require explicit source confirmation of a complete empty collection.
4. Validate the resulting Data Health evaluation. `details.lastSuccessAt` always remains the build time. A verified unchanged input adds `details.inputVerifiedAt`, `details.upstreamCollectedAt` and `details.receiptDigest`. The oldest collection time sets freshness, even after repeated captures. The last successfully fenced skip stores the signed envelope and exact snapshot IDs. A new build, failure or schedule reconfiguration clears that cache. Historical evaluations remain unchanged.

## Envelope example

The collector fills the fields from its trusted installation, immutable pipeline definition and export. The digest covers the original bytes including header and line endings. The row count excludes the header. UTC timestamps use milliseconds. Use exactly one input per connection. The underlying connections must all be complete file CSV snapshots even when the schedule mode is incremental.

```js
import { sign } from 'node:crypto';
import { jcsCanonicalJson } from '../packages/core/canonical-json.js';

const payload = {
  version: 1, owner, ontology, release, pipelineId, definitionDigest, scheduleId, actor,
  inputs: [{ connectionId, contentSha256, rows, collectedAt, complete: true }],
};
const signature = sign(null, Buffer.from(jcsCanonicalJson(payload), 'utf8'), collectorKey).toString('base64');
const receipt = JSON.stringify({ payload, signature });
```

For a positive example, collect at 10:00 UTC after the prior successful build, capture at 10:02 and evaluate at 10:05. The staleness is 300 seconds when all evidence matches. At 11:05, reusing those bytes and the same proof gives 3,900 seconds even if the scheduler ran again at 11:02. A signature from a different deployment or a receipt issued after the capture cannot refresh that input. A missing or invalid proof retains the original build-based check.
