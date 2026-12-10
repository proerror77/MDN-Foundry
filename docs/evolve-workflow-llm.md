# Evolve workflow LLM configuration

The cognitive proposal step can describe an optional `llm` object with `model: { provider, name }` and `systemPrompt`. The prompt text is preserved exactly. The existing `goal` supplies the task prompt.

This contract is staged for Evolve Phase 1. The current engine rejects workflows that carry `proposal.llm` on save and on exact-revision publication. Its shared workflow parser also rejects configured bodies read from storage. Legacy Rules can read workflow drafts, so allowing configured drafts before driver support would risk executing them with installation defaults. Steps without `llm` retain the installation model and Solution prompt.

## Admission and driver contract

Model admission requires both a current, active `model_clearances` record that matches the workflow owner and the exact provider and model name, with coverage of the required data classification, and an exact provider and model declaration in the installed driver's `supportedModels`. Missing grants or capability declarations deny. The pure validator evaluates evidence supplied by its caller. The eventual integration must resolve fresh evidence at each admission boundary and enforce the effective destination and data classification again through ModelEgress at send time.

The driver contract adds an optional fourth argument to `run` carrying `{ model, systemPrompt, workflow: { id, revision, step } }`. A configured execution requires a driver that honors the effective configuration or fails visibly. The configuration and capability types are available for the later integration and have no effect on the current driver's invocation.

## Step configuration digest

The execution trace's effective step configuration digest covers the effective `{ model: { provider, name }, systemPrompt }`. The immutable workflow revision identifies the step, its task goal, and its other authored settings. The trace binds the digest to that revision and step. For steps that use installation or Solution defaults, a future trace writer can compute the digest once it knows the effective values.

Foundry computes this local digest with `packages/core/identity.ts`'s `digest`, SHA-256 of the UTF-8 bytes from its existing `canonical` function, encoded as lowercase hexadecimal. Other repositories carry the value as an opaque reference. Evolve artifacts and receipts that receivers independently verify use `mdn-jcs-v1`, RFC 8785 JCS followed by SHA-256, over the agreed payload excluding its own digest field. A receipt can include the opaque step digest in that payload. Workflow revision body digests and other persisted Foundry identities retain their existing algorithm.
