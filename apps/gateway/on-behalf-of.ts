import { createHash, createPublicKey } from 'node:crypto';
import { compactVerify, decodeProtectedHeader } from 'jose';
import { z } from 'zod';
import { digest, type Principal } from '../../packages/core/identity.js';
import type { Database } from '../../packages/runtime/database.js';
import { verifiedJwtContext } from './auth.js';

const header = z.strictObject({
  alg: z.literal('EdDSA'), typ: z.literal('mdn-on-behalf-of+jwt'), kid: z.string().min(1).max(200),
});
const claims = z.strictObject({
  sub: z.string().min(1).max(200), ath: z.string(), iat: z.number().int(), exp: z.number().int(),
});

export async function verifyOnBehalfOf(assertion: string, token: string, keys: Record<string, string>, now: number) {
  if (!/^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/.test(assertion)) throw new Error('Invalid assertion');
  const { kid } = header.parse(decodeProtectedHeader(assertion));
  if (!Object.hasOwn(keys, kid)) throw new Error('Unknown key');
  const key = createPublicKey(keys[kid]!);
  if (key.asymmetricKeyType !== 'ed25519') throw new Error('Expected an Ed25519 key');
  const { payload } = await compactVerify(assertion, key, { algorithms: ['EdDSA'] });
  const { sub, ath, iat, exp } = claims.parse(JSON.parse(new TextDecoder('utf8', { fatal: true }).decode(payload)));
  if (exp <= iat || exp - iat > 60 || iat > now + 5 || exp <= now - 5 ||
      ath !== createHash('sha256').update(token).digest('base64url')) throw new Error('Invalid assertion');
  return sub;
}

const refused = { status: 403, code: 'on_behalf_of_not_allowed' } as const;
const invalid = { status: 401, code: 'invalid_on_behalf_of' } as const;

export async function delegateMcpRequest(db: Database, service: Principal, token: string, assertion: string) {
  const context = verifiedJwtContext(service);
  if (!context || !service.clientId || service.memberAccess || service.memberAudience) return refused;
  const row = (await db.query<{ keys: Record<string,string> }>(
    `SELECT keys FROM ${db.schema}.on_behalf_of_clients WHERE client_id=$1 AND service_owner=$2`,
    [service.clientId, service.owner])).rows[0];
  if (!row || !Object.keys(row.keys).length) return refused;
  let subject: string;
  try {
    subject = await verifyOnBehalfOf(assertion, token, row.keys, Math.floor(Date.now() / 1000));
  } catch {
    return invalid;
  }
  const owner = digest([context.issuer, context.tenant, subject]);
  if (owner === service.owner) return invalid;
  const { kid } = header.parse(decodeProtectedHeader(assertion));
  await db.query(`INSERT INTO ${db.schema}.on_behalf_of_audit (client_id,service_owner,person_owner,key_id) VALUES ($1,$2,$3,$4)`,
    [service.clientId, service.owner, owner, kid]);
  return { principal: { ...service, subject, owner, onBehalfOf: true as const } };
}
