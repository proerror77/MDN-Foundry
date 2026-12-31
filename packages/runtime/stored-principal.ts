import { z } from 'zod';
import type { Principal } from '../core/identity.js';
import type { ScopedPrincipal } from './access.js';

// The owner and actor come from the row, never from its JSON scopes.
const storedPrincipalSchema = z.object({
  scopes: z.array(z.string()),
  clientId: z.string().min(1).max(200).optional(),
  memberAccess: z.literal(true).optional(),
});

export function encodePrincipalScopes({ scopes, clientId, memberAccess }: Pick<Principal, 'scopes' | 'clientId' | 'memberAccess'>) {
  return JSON.stringify(clientId === undefined && !memberAccess ? scopes : { scopes, clientId, memberAccess });
}

export function decodePrincipal(owner: string, raw: unknown, actorOwner?: string | null): ScopedPrincipal {
  const identity = storedPrincipalSchema.parse(Array.isArray(raw) ? { scopes: raw } : raw);
  return { owner, ...(actorOwner && actorOwner !== owner ? { actorOwner } : {}), ...identity };
}

// Older workers require a string array in scopes. Keep the rest of the identity in nullable columns.
export function decodeWorkerPrincipal(
  owner: string,
  row: { scopes?: unknown; client_id?: unknown; member_access?: unknown },
  actorOwner?: string | null,
): ScopedPrincipal {
  return decodePrincipal(owner, {
    scopes: row.scopes,
    ...(row.client_id != null ? { clientId: row.client_id } : {}),
    ...(row.member_access ? { memberAccess: row.member_access } : {}),
  }, actorOwner);
}
