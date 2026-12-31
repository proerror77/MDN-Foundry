import { timingSafeEqual } from 'node:crypto';
import { createRemoteJWKSet, jwtVerify, type JWTVerifyGetKey } from 'jose';
import { z } from 'zod';
import { digest, type McpProfileName, type Principal } from '../../packages/core/identity.js';
import type { Config } from '../../packages/core/config.js';
import { parseMcpProfile } from './mcp-profiles.js';

// The verified issuer and tenant are needed only while authenticating this request.
// Keep them out of serialized principals and ignore unverified claims from other authenticators.
const jwtContexts = new WeakMap<Principal, { issuer: string; tenant: string }>();
export const verifiedJwtContext = (principal: Principal) => jwtContexts.get(principal);

export type VerifyToken = (token: string) => Promise<Principal>;
export const developmentPrincipal: Principal = { owner: 'local-developer', scopes: ['tasks:read', 'tasks:write', 'ontology:read', 'ontology:write', 'sources:Didi:read'] };
export function jwtVerifier(issuer: string, audience: string, keys: JWTVerifyGetKey, tenantClaim = 'tenant_id', memberAudience?: string): VerifyToken {
  return async token => {
    const { payload } = await jwtVerify(token, keys, { issuer, audience: memberAudience ? [audience, memberAudience] : audience, algorithms: ['RS256', 'ES256', 'EdDSA'], requiredClaims: ['exp', 'iat', 'sub', tenantClaim, 'scope'] });
    const claims = z.object({ sub: z.string().min(1), scope: z.string(), iat: z.number().int(), exp: z.number().int() }).parse(payload);
    const tenant = z.string().min(1).parse(payload[tenantClaim]);
    const clientId = z.string().min(1).max(200).safeParse(payload.client_id ?? payload.azp);
    const forMember = memberAudience && (typeof payload.aud === 'string' ? payload.aud === memberAudience : payload.aud?.includes(memberAudience));
    const rawMcpProfile = payload.foundry_mcp_profile ?? payload.mcp_profile;
    let mcpProfile: McpProfileName | undefined;
    if (rawMcpProfile !== undefined) {
      if (typeof rawMcpProfile !== 'string') throw new Error('Invalid MCP profile claim');
      mcpProfile = parseMcpProfile(rawMcpProfile, 'JWT mcp_profile claim');
    }
    const principal: Principal = {
      owner: digest([issuer, tenant, claims.sub]),
      subject: claims.sub,
      issuedAt: claims.iat,
      expiresAt: claims.exp,
      ...(forMember ? { memberAudience: true } : {}),
      scopes: claims.scope.split(/\s+/).filter(Boolean),
      ...(clientId.success ? { clientId: clientId.data } : {}),
      ...(mcpProfile ? { mcpProfile } : {}),
    };
    jwtContexts.set(principal, { issuer, tenant });
    return principal;
  };
}
export function verifier(config: Config): VerifyToken {
  if (config.EIGOS_AUTH_MODE === 'jwt') return jwtVerifier(config.OAUTH_ISSUER!, config.OAUTH_AUDIENCE!, createRemoteJWKSet(new URL(config.OAUTH_JWKS_URL!)), config.OAUTH_TENANT_CLAIM,
    config.OAUTH_MEMBER_MCP_CLIENT_ID ? config.PUBLIC_URL + '/mcp' : undefined);
  return async token => {
    const expected = Buffer.from(config.EIGOS_DEV_TOKEN!), actual = Buffer.from(token);
    if (actual.length !== expected.length || !timingSafeEqual(expected, actual)) throw new Error('Invalid access token');
    return developmentPrincipal;
  };
}
