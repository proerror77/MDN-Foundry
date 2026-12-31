import pg from 'pg';
import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import { Conflict, InvalidInput, NotFound, PermissionDenied } from '../core/identity.js';
import type { Ontology } from '../ontology/model.js';
import type { Access } from './access.js';
import type { Database, Sql } from './database.js';
import { notifySecurityCacheInvalidated } from './security.js';

/**
 * Palantir-aligned Organization & Shared Catalog graph scope primitives.
 *
 * References:
 * - Organizations and Spaces: https://www.palantir.com/docs/foundry/security/orgs-and-spaces
 * - Markings: https://www.palantir.com/docs/foundry/security/markings
 * - Object & Property Security Policies: https://www.palantir.com/docs/foundry/object-permissioning/object-security-policies
 */
export const ORG_SCOPE_PREFIX = 'org:';
export const SHARED_PUBLIC_SCOPE = 'shared:public';

/**
 * Default namespace prefixes for consumer (`memberAccess: true`) collaborative Organizations.
 *
 * Consumer tokens remain strictly isolated from operator-only Organizations (e.g. `acme`,
 * `monday`, `ops`, `company-ops`, `internal`), operator security groups, and markings.
 * Only active Organization memberships whose ID matches an allowlisted collaboration
 * prefix (`<namespace>_<id>`) are surfaced to `memberAccess` principals.
 */
export const DEFAULT_MEMBER_COLLAB_ORG_PREFIXES = Object.freeze(['coord_', 'pair_', 'trip_'] as const);

const memberCollabOrgPrefixPattern = /^[a-z][a-z0-9-]{1,23}_$/;

export const memberCollabOrgPrefixSchema = z
  .string()
  .regex(
    memberCollabOrgPrefixPattern,
    'Member collaboration organization prefix must be 2..24 lowercase alphanumeric or hyphen characters followed by "_"',
  );

const registeredMemberCollabOrgPrefixes = new Set<string>();

export const organizationIdSchema = z
  .string()
  .regex(/^[a-z0-9][a-z0-9_-]{0,63}$/, 'Organization ID must be 1..64 lowercase alphanumeric, underscore, or hyphen characters');
export const organizationRoleSchema = z.enum(['viewer', 'editor', 'admin']);
export type OrganizationRole = z.infer<typeof organizationRoleSchema>;
export const organizationStatusSchema = z.enum(['active', 'suspended']);
export type OrganizationStatus = z.infer<typeof organizationStatusSchema>;

export interface Organization {
  id: string;
  displayName: string;
  description: string | null;
  status: OrganizationStatus;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

export interface OrganizationWithRole extends Organization {
  role: OrganizationRole;
}

export interface OrganizationMembership {
  organizationId: string;
  memberOwner: string;
  role: OrganizationRole;
  addedBy: string;
  createdAt: string;
  updatedAt: string;
}

export const createOrganizationSchema = z.strictObject({
  id: organizationIdSchema,
  displayName: z.string().trim().min(1).max(200),
  description: z.string().trim().max(2000).nullable().optional(),
  members: z
    .array(
      z.strictObject({
        memberOwner: z.string().min(1).max(200),
        role: organizationRoleSchema,
      }),
    )
    .max(200)
    .optional(),
});

export const getOrganizationSchema = z.strictObject({
  organizationId: organizationIdSchema,
});

export const listOrganizationsSchema = z.strictObject({
  includeSuspended: z.boolean().optional(),
});

export const setOrganizationMemberSchema = z.strictObject({
  organizationId: organizationIdSchema,
  memberOwner: z.string().min(1).max(200),
  role: organizationRoleSchema,
});

export const removeOrganizationMemberSchema = z.strictObject({
  organizationId: organizationIdSchema,
  memberOwner: z.string().min(1).max(200),
});

export const setOrganizationStatusSchema = z.strictObject({
  organizationId: organizationIdSchema,
  status: organizationStatusSchema,
});

export function parseMemberCollaborationOrgPrefixes(raw: string): readonly string[] {
  const trimmed = raw.trim();
  if (!trimmed) return [];
  const parts = trimmed.split(',').map(part => part.trim());
  const validated: string[] = [];
  const seen = new Set<string>();
  for (const part of parts) {
    if (!memberCollabOrgPrefixPattern.test(part)) {
      throw new InvalidInput(
        `Invalid member collaboration organization prefix "${part}": must match ${memberCollabOrgPrefixPattern.source}`,
      );
    }
    if (!seen.has(part)) {
      seen.add(part);
      validated.push(part);
    }
  }
  return validated;
}

export function registerMemberCollaborationOrgPrefix(prefix: string): void {
  if (!memberCollabOrgPrefixPattern.test(prefix)) {
    throw new InvalidInput(
      `Invalid member collaboration organization prefix "${prefix}": must match ${memberCollabOrgPrefixPattern.source}`,
    );
  }
  registeredMemberCollabOrgPrefixes.add(prefix);
}

export function unregisterMemberCollaborationOrgPrefix(prefix: string): void {
  registeredMemberCollabOrgPrefixes.delete(prefix);
}

export function memberCollaborationOrgPrefixes(
  env: Record<string, string | undefined> = process.env,
): readonly string[] {
  const configured = foundryEnv('MEMBER_COLLAB_ORG_PREFIXES', env);
  const base = configured === undefined
    ? DEFAULT_MEMBER_COLLAB_ORG_PREFIXES
    : parseMemberCollaborationOrgPrefixes(configured);
  if (!registeredMemberCollabOrgPrefixes.size) return base;
  return [...new Set([...base, ...registeredMemberCollabOrgPrefixes])].sort();
}

export function isMemberCollaborationOrganizationId(
  organizationId: string,
  prefixes: readonly string[] = memberCollaborationOrgPrefixes(),
): boolean {
  if (!organizationIdSchema.safeParse(organizationId).success) return false;
  return prefixes.some(
    prefix =>
      memberCollabOrgPrefixPattern.test(prefix)
      && organizationId.startsWith(prefix)
      && organizationId.length > prefix.length,
  );
}

export function orgScopeOwner(organizationId: string): string {
  return `${ORG_SCOPE_PREFIX}${organizationIdSchema.parse(organizationId)}`;
}

export function parseOrgScopeOwner(owner: string): string | undefined {
  if (!owner.startsWith(ORG_SCOPE_PREFIX)) return undefined;
  const id = owner.slice(ORG_SCOPE_PREFIX.length);
  return organizationIdSchema.safeParse(id).success ? id : undefined;
}

export function isSharedScopeOwner(owner: string): boolean {
  return owner === SHARED_PUBLIC_SCOPE || owner.startsWith(ORG_SCOPE_PREFIX);
}

export function isPrivateOwner(owner: string): boolean {
  return Boolean(owner) && !isSharedScopeOwner(owner) && !owner.startsWith('shared:');
}

export function roleAllowsWrite(role: OrganizationRole | undefined): boolean {
  return role === 'editor' || role === 'admin';
}

export function roleAllowsAdmin(role: OrganizationRole | undefined): boolean {
  return role === 'admin';
}

export interface ScenarioScopeContext {
  readonly scenarioOwner: string;
  readonly readableScopes?: readonly string[];
  readonly writableScopes?: readonly string[];
  /** Verified compatible ancestor release digest when viewing/merging an open review/workflow Scenario across compatible publications. */
  readonly verifiedAncestorRelease?: string;
  /** True only inside `Scenarios.withReplay` transactional savepoint revalidation during `mergeInto`. */
  readonly replayVerification?: boolean;
}

const scenarioScopes = new WeakMap<Ontology, ScenarioScopeContext>();

export function setScenarioScopeContext(model: Ontology, context: ScenarioScopeContext): void {
  scenarioScopes.set(model, context);
}

export function getScenarioScopeContext(model: Ontology): ScenarioScopeContext | undefined {
  return scenarioScopes.get(model);
}

export async function assertActiveOrganizationMembers(
  db: Database,
  scopeOwner: string,
  principals: readonly string[],
  client: Sql,
  label = 'readers',
): Promise<void> {
  const orgId = parseOrgScopeOwner(scopeOwner);
  if (!orgId || !principals.length) return;
  const uniquePrincipals = [...new Set(principals)];
  const { rows } = await db.query<{ principal: string; active: boolean }>(
    `SELECT u.principal,
            EXISTS (
              SELECT 1
              FROM jsonb_array_elements(${db.schema}.active_organizations_for(u.principal)) AS item
              WHERE item->>'id' = $2
            ) AS active
       FROM unnest($1::text[]) AS u(principal)`,
    [uniquePrincipals, orgId],
    client,
  );
  const invalid = rows.filter(r => !r.active).map(r => r.principal);
  if (invalid.length) {
    throw new PermissionDenied(`Organization ${label} must be active members of organization ${orgId}`);
  }
}

async function attachOrganizationEpochTrigger(db: Database, table: 'organizations' | 'organization_members'): Promise<void> {
  const s = db.schema;
  const rel = pg.escapeLiteral(`${s}.${table}`);
  const fn = pg.escapeLiteral(`${s}.bump_security_epoch()`);
  const createTrigger = pg.escapeLiteral(
    `CREATE TRIGGER eigos_org_security_epoch AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON ${s}.${table} FOR EACH STATEMENT EXECUTE FUNCTION ${s}.bump_security_epoch()`,
  );
  await db.query(`DO $org_sec$
  DECLARE
    rel_oid regclass := to_regclass(${rel});
    fn_oid regprocedure := to_regprocedure(${fn});
  BEGIN
    IF rel_oid IS NOT NULL AND fn_oid IS NOT NULL
       AND NOT EXISTS (
         SELECT 1 FROM pg_trigger
         WHERE tgrelid = rel_oid AND tgname = 'eigos_org_security_epoch' AND NOT tgisinternal
       ) THEN
      EXECUTE ${createTrigger};
    END IF;
  END $org_sec$;`);
}

export async function initializeOrganizations(db: Database): Promise<void> {
  const s = db.schema;
  await db.query(`
    CREATE TABLE IF NOT EXISTS ${s}.organizations (
      id text PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
      display_name text NOT NULL CHECK (char_length(display_name) BETWEEN 1 AND 200),
      description text,
      status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS ${s}.organization_members (
      organization_id text NOT NULL REFERENCES ${s}.organizations(id) ON DELETE CASCADE,
      member_owner text NOT NULL CHECK (member_owner !~ '^(org:|shared:)'),
      role text NOT NULL CHECK (role IN ('viewer', 'editor', 'admin')),
      added_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (organization_id, member_owner)
    );
    CREATE INDEX IF NOT EXISTS organization_members_by_member
      ON ${s}.organization_members(member_owner, organization_id);
    CREATE OR REPLACE FUNCTION ${s}.active_organizations_for(target_owner text)
    RETURNS jsonb
    LANGUAGE sql
    STABLE
    SECURITY DEFINER
    SET search_path = pg_catalog
    AS $org_fn$
      SELECT COALESCE(
        pg_catalog.jsonb_agg(
          pg_catalog.jsonb_build_object('id', o.id, 'role', m.role)
          ORDER BY o.id COLLATE "C"
        ),
        '[]'::jsonb
      )
      FROM ${s}.organizations o
      JOIN ${s}.organization_members m ON m.organization_id = o.id
      WHERE m.member_owner = target_owner
        AND o.status = 'active';
    $org_fn$;
    GRANT EXECUTE ON FUNCTION ${s}.active_organizations_for(text) TO PUBLIC;
  `);
  await attachOrganizationEpochTrigger(db, 'organizations');
  await attachOrganizationEpochTrigger(db, 'organization_members');
}

type OrgRow = {
  id: string;
  display_name: string;
  description: string | null;
  status: OrganizationStatus;
  created_by: string;
  created_at: Date | string;
  updated_at: Date | string;
};

type MemberRow = {
  organization_id: string;
  member_owner: string;
  role: OrganizationRole;
  added_by: string;
  created_at: Date | string;
  updated_at: Date | string;
};

const toIso = (value: Date | string): string => (value instanceof Date ? value.toISOString() : new Date(value).toISOString());

const formatOrg = (row: OrgRow): Organization => ({
  id: row.id,
  displayName: row.display_name,
  description: row.description,
  status: row.status,
  createdBy: row.created_by,
  createdAt: toIso(row.created_at),
  updatedAt: toIso(row.updated_at),
});

const formatMember = (row: MemberRow): OrganizationMembership => ({
  organizationId: row.organization_id,
  memberOwner: row.member_owner,
  role: row.role,
  addedBy: row.added_by,
  createdAt: toIso(row.created_at),
  updatedAt: toIso(row.updated_at),
});

export class Organizations {
  constructor(private readonly db: Database) {}

  private requireActor(access: Access): string {
    const actor = access.actorOwner;
    if (!isPrivateOwner(actor)) {
      throw new PermissionDenied('Organization management requires a verified user or service principal');
    }
    return actor;
  }

  private async lockOrg(organizationId: string, client: Sql): Promise<void> {
    await this.db.query(
      'SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
      [this.db.lockKey('organization', organizationId)],
      client,
    );
  }

  private isPlatformOperator(access: Access): boolean {
    if (access.principal.memberAccess) return false;
    return (
      access.allows({ ontology: 'Eigos', resource: 'Eigos', permission: 'manage_definition' }) ||
      access.allows({ ontology: '*', resource: '*', permission: 'manage_definition' })
    );
  }

  private async hasActiveConsumerAccount(actor: string, client: Sql): Promise<boolean> {
    const { rows } = await this.db.query<{ active: boolean }>(
      `SELECT EXISTS (
         SELECT 1 FROM ${this.db.schema}.accounts
         WHERE owner = $1 AND status = 'active' AND approved_at IS NOT NULL AND revoked_at IS NULL
       ) AS active`,
      [actor],
      client,
    );
    return rows[0]?.active === true;
  }

  private async enforceMemberCollabBoundary(access: Access, organizationId: string, client: Sql): Promise<void> {
    if (!access.principal.memberAccess) return;
    if (!isMemberCollaborationOrganizationId(organizationId)) {
      throw new PermissionDenied('Organization access denied');
    }
    const actor = this.requireActor(access);
    if (!(await this.hasActiveConsumerAccount(actor, client))) {
      throw new PermissionDenied('Organization access denied');
    }
  }

  private async requireMemberOrOperator(
    access: Access,
    organizationId: string,
    client: Sql,
    requireAdmin = false,
  ): Promise<{ org: OrgRow; role: OrganizationRole | undefined }> {
    await this.enforceMemberCollabBoundary(access, organizationId, client);
    const s = this.db.schema;
    const actor = this.requireActor(access);
    const orgRow = (
      await this.db.query<OrgRow>(
        `SELECT id, display_name, description, status, created_by, created_at, updated_at
         FROM ${s}.organizations WHERE id = $1`,
        [organizationId],
        client,
      )
    ).rows[0];
    if (!orgRow) throw new NotFound('Organization is unavailable');
    // Active organization roles in Access already intersect both memberships.
    // A direct administrator retains the separate suspended-organization path.
    if (access.serviceOwner) {
      const role = access.organizationRole(organizationId);
      if (!role || (requireAdmin && !roleAllowsAdmin(role))) throw new PermissionDenied('Organization access denied');
      return { org: orgRow, role };
    }
    const memberRow = (
      await this.db.query<{ role: OrganizationRole }>(
        `SELECT role FROM ${s}.organization_members WHERE organization_id = $1 AND member_owner = $2`,
        [organizationId, actor],
        client,
      )
    ).rows[0];
    const operator = this.isPlatformOperator(access);
    if (requireAdmin) {
      if (!roleAllowsAdmin(memberRow?.role) && !operator) {
        throw new PermissionDenied('Organization administration requires an admin role');
      }
      return { org: orgRow, role: memberRow?.role };
    }
    if ((!memberRow || (orgRow.status !== 'active' && !roleAllowsAdmin(memberRow.role))) && !operator) {
      throw new PermissionDenied('Organization access denied');
    }
    return { org: orgRow, role: memberRow?.role };
  }

  async create(access: Access, raw: unknown, suppliedClient?: Sql): Promise<Organization> {
    const input = createOrganizationSchema.parse(raw);
    const actor = this.requireActor(access);
    for (const member of input.members ?? []) {
      if (!isPrivateOwner(member.memberOwner)) {
        throw new InvalidInput('Organization members must be individual owner identities');
      }
    }
    const run = async (client: Sql) => {
      await access.refresh(client);
      await this.enforceMemberCollabBoundary(access, input.id, client);
      await this.lockOrg(input.id, client);
      const s = this.db.schema;
      const inserted = await this.db.query<OrgRow>(
        `INSERT INTO ${s}.organizations(id, display_name, description, status, created_by)
         VALUES ($1, $2, $3, 'active', $4)
         ON CONFLICT (id) DO NOTHING
         RETURNING id, display_name, description, status, created_by, created_at, updated_at`,
        [input.id, input.displayName, input.description ?? null, actor],
        client,
      );
      if (!inserted.rows[0]) throw new Conflict(`Organization ${input.id} already exists`);
      const memberMap = new Map<string, OrganizationRole>();
      for (const member of input.members ?? []) memberMap.set(member.memberOwner, member.role);
      // Creator is always an admin unless another explicit admin exists, and creator defaults to admin.
      memberMap.set(actor, 'admin');
      for (const [memberOwner, role] of memberMap) {
        await this.db.query(
          `INSERT INTO ${s}.organization_members(organization_id, member_owner, role, added_by)
           VALUES ($1, $2, $3, $4)`,
          [input.id, memberOwner, role, actor],
          client,
        );
      }
      this.db.recordTouchedScope(client, orgScopeOwner(input.id));
      return formatOrg(inserted.rows[0]);
    };
    const created = suppliedClient ? await run(suppliedClient) : await this.db.transaction(run);
    notifySecurityCacheInvalidated(this.db);
    await access.refresh(suppliedClient);
    return created;
  }

  async get(access: Access, raw: unknown, client: Sql = this.db.pool): Promise<Organization & { role?: OrganizationRole }> {
    const { organizationId } = getOrganizationSchema.parse(raw);
    await access.refresh(client);
    const { org, role } = await this.requireMemberOrOperator(access, organizationId, client, false);
    return { ...formatOrg(org), ...(role ? { role } : {}) };
  }

  async list(access: Access, raw: unknown = {}, client: Sql = this.db.pool): Promise<OrganizationWithRole[]> {
    const input = listOrganizationsSchema.parse(raw ?? {});
    const actor = this.requireActor(access);
    await access.refresh(client);
    const collabPrefixes = access.principal.memberAccess ? memberCollaborationOrgPrefixes() : undefined;
    if (access.principal.memberAccess && !(await this.hasActiveConsumerAccount(actor, client))) {
      return [];
    }
    const s = this.db.schema;
    const { rows } = await this.db.query<OrgRow & { role: OrganizationRole }>(
      `SELECT o.id, o.display_name, o.description, o.status, o.created_by, o.created_at, o.updated_at, m.role
       FROM ${s}.organizations o
       JOIN ${s}.organization_members m ON m.organization_id = o.id
       WHERE m.member_owner = $1
         AND ($2::boolean OR o.status = 'active')
       ORDER BY o.id COLLATE "C"`,
      [actor, Boolean(input.includeSuspended)],
      client,
    );
    if (access.serviceOwner) {
      return rows.flatMap(row => {
        const role = access.organizationRole(row.id);
        return role ? [{ ...formatOrg(row), role }] : [];
      });
    }
    if (collabPrefixes) {
      return rows
        .filter(row => isMemberCollaborationOrganizationId(row.id, collabPrefixes))
        .map(row => ({ ...formatOrg(row), role: row.role }));
    }
    return rows.map(row => ({ ...formatOrg(row), role: row.role }));
  }

  async listMembers(access: Access, raw: unknown, client: Sql = this.db.pool): Promise<OrganizationMembership[]> {
    const { organizationId } = getOrganizationSchema.parse(raw);
    await access.refresh(client);
    await this.requireMemberOrOperator(access, organizationId, client, false);
    const s = this.db.schema;
    const { rows } = await this.db.query<MemberRow>(
      `SELECT organization_id, member_owner, role, added_by, created_at, updated_at
       FROM ${s}.organization_members
       WHERE organization_id = $1
       ORDER BY member_owner COLLATE "C"`,
      [organizationId],
      client,
    );
    return rows.map(formatMember);
  }

  async setMember(access: Access, raw: unknown, suppliedClient?: Sql): Promise<OrganizationMembership> {
    const input = setOrganizationMemberSchema.parse(raw);
    if (!isPrivateOwner(input.memberOwner)) {
      throw new InvalidInput('Organization members must be individual owner identities');
    }
    const actor = this.requireActor(access);
    const run = async (client: Sql) => {
      await access.refresh(client);
      await this.lockOrg(input.organizationId, client);
      await this.requireMemberOrOperator(access, input.organizationId, client, true);
      const s = this.db.schema;
      if (input.role !== 'admin') {
        const admins = (
          await this.db.query<{ member_owner: string }>(
            `SELECT member_owner FROM ${s}.organization_members WHERE organization_id = $1 AND role = 'admin'`,
            [input.organizationId],
            client,
          )
        ).rows;
        if (admins.length === 1 && admins[0]!.member_owner === input.memberOwner) {
          throw new Conflict('Cannot demote the last admin of an organization');
        }
      }
      const upserted = await this.db.query<MemberRow>(
        `INSERT INTO ${s}.organization_members(organization_id, member_owner, role, added_by)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (organization_id, member_owner) DO UPDATE
           SET role = excluded.role, added_by = excluded.added_by, updated_at = now()
         RETURNING organization_id, member_owner, role, added_by, created_at, updated_at`,
        [input.organizationId, input.memberOwner, input.role, actor],
        client,
      );
      this.db.recordTouchedScope(client, orgScopeOwner(input.organizationId));
      return formatMember(upserted.rows[0]!);
    };
    const membership = suppliedClient ? await run(suppliedClient) : await this.db.transaction(run);
    notifySecurityCacheInvalidated(this.db);
    await access.refresh(suppliedClient);
    return membership;
  }

  async removeMember(access: Access, raw: unknown, suppliedClient?: Sql): Promise<{ removed: boolean }> {
    const input = removeOrganizationMemberSchema.parse(raw);
    const actor = this.requireActor(access);
    const run = async (client: Sql) => {
      await access.refresh(client);
      await this.lockOrg(input.organizationId, client);
      const selfLeave = !access.serviceOwner && input.memberOwner === actor;
      await this.requireMemberOrOperator(access, input.organizationId, client, !selfLeave);
      const s = this.db.schema;
      const admins = (
        await this.db.query<{ member_owner: string }>(
          `SELECT member_owner FROM ${s}.organization_members WHERE organization_id = $1 AND role = 'admin'`,
          [input.organizationId],
          client,
        )
      ).rows;
      if (admins.length === 1 && admins[0]!.member_owner === input.memberOwner) {
        throw new Conflict('Cannot remove the last admin of an organization');
      }
      const deleted = await this.db.query(
        `DELETE FROM ${s}.organization_members WHERE organization_id = $1 AND member_owner = $2`,
        [input.organizationId, input.memberOwner],
        client,
      );
      this.db.recordTouchedScope(client, orgScopeOwner(input.organizationId));
      return { removed: (deleted.rowCount ?? 0) > 0 };
    };
    const out = suppliedClient ? await run(suppliedClient) : await this.db.transaction(run);
    notifySecurityCacheInvalidated(this.db);
    await access.refresh(suppliedClient);
    return out;
  }

  async setStatus(access: Access, raw: unknown, suppliedClient?: Sql): Promise<Organization> {
    const input = setOrganizationStatusSchema.parse(raw);
    const run = async (client: Sql) => {
      await access.refresh(client);
      await this.lockOrg(input.organizationId, client);
      await this.requireMemberOrOperator(access, input.organizationId, client, true);
      const s = this.db.schema;
      const updated = await this.db.query<OrgRow>(
        `UPDATE ${s}.organizations SET status = $2, updated_at = now()
         WHERE id = $1
         RETURNING id, display_name, description, status, created_by, created_at, updated_at`,
        [input.organizationId, input.status],
        client,
      );
      if (!updated.rows[0]) throw new NotFound('Organization is unavailable');
      this.db.recordTouchedScope(client, orgScopeOwner(input.organizationId));
      return formatOrg(updated.rows[0]);
    };
    const org = suppliedClient ? await run(suppliedClient) : await this.db.transaction(run);
    notifySecurityCacheInvalidated(this.db);
    await access.refresh(suppliedClient);
    return org;
  }
}
