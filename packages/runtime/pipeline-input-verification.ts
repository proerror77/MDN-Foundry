import { createPublicKey, verify } from 'node:crypto';
import { constants } from 'node:fs';
import { open } from 'node:fs/promises';
import { isAbsolute, join } from 'node:path';
import { z } from 'zod';
import { jcsCanonicalJson, jcsDigest } from '../core/canonical-json.js';
import { foundryEnv } from '../core/env-compat.js';
import { digest } from '../core/identity.js';
import { classificationSchema } from '../ontology/classification.js';
import { Access } from './access.js';
import { authorizeDatasourceAccess } from './data-connections.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './published-ontology.js';
import { SHARED_PUBLIC_SCOPE } from './organizations.js';
import { pipelineDefinitionBodySchema } from './pipelines.js';

const sha = z.string().regex(/^[a-f0-9]{64}$/);
const envelope = z.strictObject({
  payload: z.strictObject({
    version: z.literal(1),
    owner: z.string().min(1),
    ontology: z.string().min(1),
    release: sha,
    pipelineId: z.uuid(),
    definitionDigest: sha,
    scheduleId: z.uuid(),
    actor: z.string().min(1),
    inputs: z.array(z.strictObject({
      connectionId: z.uuid(),
      contentSha256: sha,
      rows: z.int().nonnegative(),
      collectedAt: z.iso.datetime({ precision: 3 }),
      complete: z.literal(true),
    })).min(1),
  }),
  signature: z.base64().length(88),
});
const observation = z.strictObject({
  receipt: envelope,
  snapshotIds: z.array(z.uuid()).min(1),
  buildId: z.uuid(),
  claim: z.uuid().optional(),
});

function verified(raw: unknown) {
  const parsed = envelope.safeParse(raw);
  const rawPem = foundryEnv('PIPELINE_RECEIPT_PUBLIC_KEY');
  const pem = rawPem && !rawPem.includes('\n') && rawPem.includes('\\n')
    ? rawPem.replace(/\\n/g, '\n')
    : rawPem;
  if (!parsed.success || !pem?.startsWith('-----BEGIN PUBLIC KEY-----')) return false;
  try {
    const key = createPublicKey(pem);
    const signature = Buffer.from(parsed.data.signature, 'base64');
    return key.asymmetricKeyType === 'ed25519' && signature.length === 64 &&
      verify(null, Buffer.from(jcsCanonicalJson(parsed.data.payload)), key, signature);
  } catch {
    return false;
  }
}

// The scheduler pins the receipt and the exact snapshots under its existing lease fence.
// Unavailable evidence must never interrupt ordinary ingestion or make it look fresher.
export async function readInputVerification(scheduleId: string, buildId: string, snapshotIds: string[]) {
  const directory = foundryEnv('PIPELINE_RECEIPT_DIR');
  if (!directory || !isAbsolute(directory) || !z.uuid().safeParse(scheduleId).success) return null;
  try {
    const fd = await open(join(directory, scheduleId + '.json'), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      const stat = await fd.stat();
      if (!stat.isFile() || stat.size > 64 * 1024) return null;
      const receipt: unknown = JSON.parse(await fd.readFile('utf8'));
      return verified(receipt) ? { receipt, buildId, snapshotIds } : null;
    } finally {
      await fd.close();
    }
  } catch {
    return null;
  }
}

/**
 * Accept a complete, signed acquisition only if the last successful build consumed
 * exactly the same inputs on this publication. Never use the schedule clock as
 * a substitute for the oldest upstream collection time.
 */
export async function verifiedInputTimes(
  db: Database, client: Sql, access: Access, model: PublishedOntology, pipelineId: string,
  buildId: string, finishedAt: Date, now: Date,
) {
  if (!foundryEnv('PIPELINE_RECEIPT_DIR') || !foundryEnv('PIPELINE_RECEIPT_PUBLIC_KEY')) return null;
  const s = db.schema;
  const owner = access.principal.owner;
  const ontology = model.document.id;
  const { rows: [schedule] } = await db.query(
    `SELECT sc.id, sc.created_by, sc.client_id, sc.last_run_at, sc.input_verification,
            sc.claim_token, (sc.claim_token IS NOT NULL AND sc.lease_until > clock_timestamp()) AS lease_active,
            p.definition_digest, p.definition, p.target_datasource,
            b.input_snapshot_ids, b.output_classification
       FROM ${s}.pipeline_sync_schedules sc
       JOIN ${s}.pipeline_definitions p ON p.id=sc.pipeline_id AND p.owner=sc.owner AND p.ontology=sc.ontology
       JOIN ${s}.pipeline_builds b ON b.id=sc.last_build_id AND b.pipeline_id=p.id AND b.owner=p.owner AND b.ontology=p.ontology
      WHERE sc.owner=$1 AND sc.ontology=$2 AND sc.pipeline_id=$3 AND sc.last_build_id=$4
        AND sc.skip_unchanged AND sc.enabled AND sc.last_error IS NULL
        AND sc.consecutive_failures=0 AND sc.input_verification IS NOT NULL
        AND sc.last_run_at > b.finished_at AND sc.last_run_at <= $5
        AND b.release=$6 AND b.state='succeeded' AND b.quarantined_rows=0 AND b.mode <> 'replay_quarantined'
        AND NOT EXISTS (SELECT 1 FROM unnest(b.index_tx_ids) AS x(id)
          LEFT JOIN ${s}.index_transactions t ON t.id=x.id WHERE t.state IS DISTINCT FROM 'applied')`,
    [owner, ontology, pipelineId, buildId, now, model.release], client,
  );
  if (!schedule) return null;
  const scheduleCreator = String(schedule.created_by ?? '');
  if (!scheduleCreator) return null;

  const parsed = observation.safeParse(schedule.input_verification);
  const def = pipelineDefinitionBodySchema.safeParse(schedule.definition);
  if (!parsed.success || !def.success) return null;
  const { receipt, snapshotIds } = parsed.data;
  const p = receipt.payload;
  const n = def.data.inputs.length;
  if (parsed.data.buildId !== buildId || p.owner !== owner || p.ontology !== ontology || p.actor !== scheduleCreator ||
      p.release !== model.release || p.pipelineId !== pipelineId || p.scheduleId !== schedule.id ||
      p.definitionDigest !== schedule.definition_digest ||
      p.definitionDigest !== digest({ targetDatasource: schedule.target_datasource, definition: def.data }) ||
      n !== p.inputs.length || n !== schedule.input_snapshot_ids.length || n !== new Set(snapshotIds).size ||
      n !== snapshotIds.length || n !== new Set(p.inputs.map(i => i.connectionId)).size) return null;
  let creatorAccess: Access;
  try {
    if (!verified(receipt)) return null;
    if (scheduleCreator === access.actorOwner && (schedule.client_id ?? undefined) === access.principal.clientId) {
      creatorAccess = access;
    } else {
      const baseCreator = await Access.load(
        db,
        { owner: scheduleCreator, clientId: schedule.client_id ?? undefined, scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'] },
        client,
        [ontology],
      );
      creatorAccess = owner.startsWith('org:')
        ? baseCreator.forOrganization(owner.slice(4))
        : owner === SHARED_PUBLIC_SCOPE
          ? baseCreator.forSharedCatalog()
          : baseCreator;
    }
    if (creatorAccess.principal.owner !== owner || !creatorAccess.canWriteScope(owner)) return null;
    const outputCls = classificationSchema.parse(schedule.output_classification);
    authorizeDatasourceAccess(creatorAccess, model, schedule.target_datasource, true);
    creatorAccess.requireDataClassification(outputCls);
    authorizeDatasourceAccess(access, model, schedule.target_datasource, false);
    access.requireDataClassification(outputCls);
  } catch {
    return null;
  }
  const claimToken = schedule.claim_token === null ? null : String(schedule.claim_token);
  if (claimToken === null ? parsed.data.claim !== undefined : parsed.data.claim !== claimToken) {
    return null;
  }
  const activeClaim = claimToken !== null && schedule.lease_active === true;
  const { rows } = await db.query(
    `SELECT c.id, c.name, c.datasource, c.classification, i.snapshot_digest, i.row_count
       FROM ${s}.input_snapshots i
       JOIN ${s}.data_connections c ON c.id=i.connection_id AND c.owner=i.owner AND c.ontology=i.ontology
       JOIN ${s}.input_snapshots old ON old.connection_id=c.id AND old.owner=c.owner AND old.ontology=c.ontology
      WHERE i.owner=$1 AND i.ontology=$2 AND i.id=ANY($3::uuid[]) AND old.id=ANY($4::uuid[])
        AND i.created_by=$5 AND i.observed_at=$6 AND i.id<>old.id
        AND c.kind='file_csv' AND c.sync_mode='snapshot' AND c.updated_at <= old.created_at
        AND i.complete_input AND old.complete_input AND i.snapshot_digest=old.snapshot_digest
        AND i.schema_json=old.schema_json AND i.row_count=old.row_count AND i.capture_options=old.capture_options
        AND i.classification=old.classification AND i.classification=c.classification
        AND i.watermark_from IS NOT DISTINCT FROM old.watermark_from
        AND i.watermark_to IS NOT DISTINCT FROM old.watermark_to
        AND NOT EXISTS (
          SELECT 1 FROM ${s}.input_snapshots newer
           WHERE newer.connection_id=c.id AND newer.owner=c.owner AND newer.ontology=c.ontology
             AND newer.observed_at>i.observed_at
             AND (
               NOT $7::boolean
               OR newer.created_by IS DISTINCT FROM $5
               OR newer.complete_input IS DISTINCT FROM true
               OR newer.snapshot_digest IS DISTINCT FROM i.snapshot_digest
               OR newer.schema_json IS DISTINCT FROM i.schema_json
               OR newer.row_count IS DISTINCT FROM i.row_count
               OR newer.capture_options IS DISTINCT FROM i.capture_options
               OR newer.classification IS DISTINCT FROM i.classification
               OR newer.watermark_from IS DISTINCT FROM i.watermark_from
               OR newer.watermark_to IS DISTINCT FROM i.watermark_to
             )
        )`,
    [owner, ontology, snapshotIds, schedule.input_snapshot_ids, scheduleCreator, schedule.last_run_at, activeClaim], client,
  );
  if (rows.length !== n || new Set(rows.map(r => r.id)).size !== n) return null;
  const verifiedAt = new Date(schedule.last_run_at).getTime();
  let oldest = verifiedAt;
  for (const input of def.data.inputs) {
    const row = rows.find(r => r.name === input.connectionName);
    const proof = row && p.inputs.find(i => i.connectionId === row.id);
    if (!row || !proof || proof.contentSha256 !== row.snapshot_digest || proof.rows !== Number(row.row_count)) return null;
    const collected = Date.parse(proof.collectedAt);
    if (!Number.isFinite(collected) || collected > verifiedAt || collected <= finishedAt.getTime()) return null;
    oldest = Math.min(oldest, collected);
    try {
      const rowCls = classificationSchema.parse(row.classification);
      authorizeDatasourceAccess(creatorAccess, model, row.datasource, true);
      creatorAccess.requireDataClassification(rowCls);
      authorizeDatasourceAccess(access, model, row.datasource, false);
      access.requireDataClassification(rowCls);
    } catch {
      return null;
    }
  }
  return {
    upstreamCollectedAt: new Date(oldest).toISOString(),
    inputVerifiedAt: new Date(verifiedAt).toISOString(),
    receiptDigest: jcsDigest(receipt),
  };
}
