import { once } from 'node:events';
import type express from 'express';
import type { Request, Response } from 'express';
import type pg from 'pg';
import { z } from 'zod';
import {
  digest,
  PermissionDenied,
  RateLimitedError,
  requireScope,
  type Principal,
} from '../../packages/core/identity.js';
import { ontologyName, type ObjectData } from '../../packages/ontology/schema.js';
import { Access } from '../../packages/runtime/access.js';
import type { Database } from '../../packages/runtime/database.js';
import type { Metadata } from '../../packages/runtime/metadata.js';
import type { PublishedOntology } from '../../packages/runtime/published-ontology.js';
import { Objects } from '../../packages/runtime/objects.js';
import { querySchema } from '../../packages/runtime/query-contract.js';
import { organizationIdSchema } from '../../packages/runtime/organizations.js';
import type { Scenarios } from '../../packages/runtime/scenarios.js';
import { principalScopeFingerprint } from '../../packages/runtime/services.js';

const MAX_TOTAL_SUBSCRIPTIONS = 500;
const MAX_SUBSCRIPTIONS_PER_OWNER = 50;

const flatSubscribeSchema = querySchema.extend({
  objectType: z.string().optional(),
  type: z.string().optional(),
  organization: organizationIdSchema.optional(),
  scenarioId: z.uuid().optional(),
  heartbeatMs: z.number().int().min(100).max(60_000).default(15_000),
  pollIntervalMs: z.number().int().min(100).max(10_000).default(1_000),
});

const wrappedSubscribeSchema = z.strictObject({
  query: querySchema,
  organization: organizationIdSchema.optional(),
  scenarioId: z.uuid().optional(),
  heartbeatMs: z.number().int().min(100).max(60_000).default(15_000),
  pollIntervalMs: z.number().int().min(100).max(10_000).default(1_000),
});

type ParsedSubscriptionRequest = {
  query: z.output<typeof querySchema>;
  organization?: string;
  scenarioId?: string;
  heartbeatMs: number;
  pollIntervalMs: number;
};

function parseSubscriptionBody(raw: unknown): ParsedSubscriptionRequest {
  if (raw && typeof raw === 'object' && !Array.isArray(raw) && 'query' in raw) {
    const parsed = wrappedSubscribeSchema.parse(raw);
    return {
      query: parsed.query,
      organization: parsed.organization,
      scenarioId: parsed.scenarioId,
      heartbeatMs: parsed.heartbeatMs,
      pollIntervalMs: parsed.pollIntervalMs,
    };
  }
  const rec = (raw && typeof raw === 'object' && !Array.isArray(raw) ? raw : {}) as Record<string, unknown>;
  const { organization, scenarioId, heartbeatMs, pollIntervalMs, objectType, ...rest } = rec;
  const normalizedQuery = {
    ...rest,
    type: rest.type ?? objectType,
  };
  const parsedFlat = flatSubscribeSchema.parse({
    ...normalizedQuery,
    ...(organization !== undefined ? { organization } : {}),
    ...(scenarioId !== undefined ? { scenarioId } : {}),
    ...(heartbeatMs !== undefined ? { heartbeatMs } : {}),
    ...(pollIntervalMs !== undefined ? { pollIntervalMs } : {}),
  });
  const parsedQuery = querySchema.parse(normalizedQuery);
  return {
    query: parsedQuery,
    organization: parsedFlat.organization,
    scenarioId: parsedFlat.scenarioId,
    heartbeatMs: parsedFlat.heartbeatMs,
    pollIntervalMs: parsedFlat.pollIntervalMs,
  };
}

interface SubscriberEntry {
  readonly owner: string;
  readonly getScopes: () => readonly string[];
  readonly wake: () => void;
  readonly close: () => void;
}

/**
 * Multiplexes PostgreSQL `LISTEN eigos_change_commits` + `LISTEN eigos_changes` over at most one
 * pooled `pg.PoolClient` for all active ObjectSet SSE subscribers on this Gateway instance.
 * Automatically releases the PG client as soon as the last subscriber disconnects.
 */
export class ChangeCommitWakeHub {
  private readonly subscribers = new Set<SubscriberEntry>();
  private readonly ownerCounts = new Map<string, number>();
  private listener: pg.PoolClient | undefined;
  private listenerBroken = true;
  private connecting: Promise<void> | undefined;
  private retryTimer: ReturnType<typeof setTimeout> | undefined;
  private consecutiveErrors = 0;

  constructor(private readonly db: Database) {}

  get activeCount(): number {
    return this.subscribers.size;
  }

  register(entry: SubscriberEntry): () => void {
    const currentOwnerCount = this.ownerCounts.get(entry.owner) ?? 0;
    if (this.subscribers.size >= MAX_TOTAL_SUBSCRIPTIONS || currentOwnerCount >= MAX_SUBSCRIPTIONS_PER_OWNER) {
      throw new RateLimitedError('Too many active ObjectSet subscriptions', { retryAfter: 5 });
    }
    this.subscribers.add(entry);
    this.ownerCounts.set(entry.owner, currentOwnerCount + 1);
    this.ensureListener();

    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.subscribers.delete(entry);
      const nextCount = (this.ownerCounts.get(entry.owner) ?? 1) - 1;
      if (nextCount <= 0) this.ownerCounts.delete(entry.owner);
      else this.ownerCounts.set(entry.owner, nextCount);
      if (this.subscribers.size === 0) {
        void this.teardownListener();
      }
    };
  }

  closeAll(): void {
    for (const entry of [...this.subscribers]) {
      entry.close();
    }
    void this.teardownListener();
  }

  private clearRetryTimer(): void {
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
    }
  }

  private ensureListener(): void {
    if (this.subscribers.size === 0 || !this.listenerBroken || this.connecting || this.retryTimer) {
      return;
    }
    this.connecting = this.connectListener()
      .catch(() => {
        this.listenerBroken = true;
        if (this.subscribers.size === 0) return;
        this.consecutiveErrors++;
        const delayMs = Math.min(10_000, 250 * (2 ** Math.min(this.consecutiveErrors - 1, 5)));
        this.retryTimer = setTimeout(() => {
          this.retryTimer = undefined;
          this.ensureListener();
        }, delayMs);
        this.retryTimer.unref();
      })
      .finally(() => {
        this.connecting = undefined;
      });
  }

  private async connectListener(): Promise<void> {
    if (this.subscribers.size === 0) return;
    const prev = this.listener;
    this.listener = undefined;
    if (prev) {
      try { prev.release(true); } catch { /* Pool may have already evicted broken client. */ }
    }
    const client = await this.db.pool.connect();
    if (this.subscribers.size === 0) {
      try { client.release(); } catch { /* Already released. */ }
      return;
    }
    this.listener = client;
    this.listenerBroken = false;
    client.on('notification', (msg) => {
      if (msg.channel === 'eigos_change_commits' && msg.payload) {
        try {
          const parsed = JSON.parse(msg.payload) as { schema?: string; owner?: string };
          const expectedSchema = this.db.schema.replace(/^"|"$/g, '').replaceAll('""', '"');
          if (parsed.schema && parsed.schema !== expectedSchema) return;
          const changedOwner = typeof parsed.owner === 'string' ? parsed.owner : undefined;
          for (const sub of this.subscribers) {
            if (!changedOwner || sub.getScopes().includes(changedOwner)) {
              sub.wake();
            }
          }
          return;
        } catch {
          // Fall through to wake all subscribers if payload is malformed.
        }
      }
      for (const sub of this.subscribers) {
        sub.wake();
      }
    });
    client.on('error', () => {
      if (this.listener === client) {
        this.listenerBroken = true;
        this.ensureListener();
      }
      for (const sub of this.subscribers) {
        sub.wake();
      }
    });
    try {
      await client.query('LISTEN eigos_change_commits');
      await client.query('LISTEN eigos_changes');
      if (this.subscribers.size === 0) {
        await this.teardownListener();
        return;
      }
    } catch (error) {
      if (this.listener === client) {
        this.listener = undefined;
        this.listenerBroken = true;
      }
      try { client.release(true); } catch { /* Already released. */ }
      throw error;
    }
    this.consecutiveErrors = 0;
    // Wake subscribers once after (re)connect in case commits arrived while disconnected.
    for (const sub of this.subscribers) {
      sub.wake();
    }
  }

  private async teardownListener(): Promise<void> {
    this.clearRetryTimer();
    const active = this.listener;
    this.listener = undefined;
    const wasBroken = this.listenerBroken;
    this.listenerBroken = true;
    if (!active) return;
    if (!wasBroken) {
      await active.query('UNLISTEN eigos_change_commits').catch(() => {});
      await active.query('UNLISTEN eigos_changes').catch(() => {});
    }
    try { active.release(wasBroken); } catch { /* Already released. */ }
  }
}

async function latestCommitForScopes(db: Database, access: Access, ontology: string): Promise<string> {
  const scopes = [...access.readableScopes];
  if (!scopes.length) return '0';
  return db.withOwner(
    access.actorOwner,
    async () => {
      const { rows: [row] } = await db.query<{ commit: string }>(
        `SELECT coalesce(max(commit_seq), 0)::text AS commit
         FROM ${db.schema}.change_commits
         WHERE owner = ANY($1::text[])`,
        [scopes],
      );
      return String(row?.commit ?? '0');
    },
    { memberAccess: Boolean(access.principal.memberAccess), ontology },
  );
}

function objectKey(item: ObjectData): string {
  return `${item.ref.type}\0${item.ref.id}`;
}

function objectFingerprint(item: ObjectData): string {
  return digest({ revision: item.revision, properties: item.properties });
}

export interface ObjectSetSubscriptionMountDeps {
  db: Database;
  metadata: Metadata;
  scenarios: Scenarios;
  principal: (req: Request) => Principal;
  confirmReadAccess: (access: Access) => Promise<void>;
  authorizeMemberRequest?: (req: Request) => Promise<void>;
}

/**
 * Mounts `POST /api/v2/ontologies/:ontology/object-sets/subscribe` (Server-Sent Events) backed by
 * `change_commits`, multiplexed PostgreSQL `LISTEN`, and per-event `Access` re-authorization
 * (strict CBAC, row-policy, and cell-masking enforcement with zero forbidden ID leakage).
 */
export function mountObjectSetSubscriptions(
  app: express.Express,
  deps: ObjectSetSubscriptionMountDeps,
): ChangeCommitWakeHub {
  const wakeHub = new ChangeCommitWakeHub(deps.db);

  app.post('/api/v2/ontologies/:ontology/object-sets/subscribe', async (req: Request, res: Response) => {
    const p = deps.principal(req);
    requireScope(p, p.memberAccess ? 'tasks:read' : 'ontology:read');
    const targetOntology = ontologyName.parse(String(req.params.ontology));
    const parsed = parseSubscriptionBody(req.body);
    if (deps.authorizeMemberRequest) {
      await deps.authorizeMemberRequest(req);
    }

    const evaluateSnapshot = async (): Promise<{
      model: PublishedOntology;
      access: Access;
      items: ObjectData[];
      commit: string;
      securityTag: string;
    }> =>
      // Explicitly bind each subscriber's own RLS owner/member/ontology context on EVERY
      // initial, poll, and NOTIFY-triggered evaluation so a shared PG LISTEN PoolClient
      // never leaks the first subscriber's AsyncLocalStorage owner context into other tenants.
      deps.db.withOwner(
        p.owner,
        async () => {
          if (deps.authorizeMemberRequest) {
            await deps.authorizeMemberRequest(req);
          }
          const loadedAccess = await Access.load(deps.db, p, undefined, [targetOntology]);
          const access = parsed.organization !== undefined
            ? loadedAccess.forOrganization(parsed.organization)
            : loadedAccess;
          if (parsed.organization !== undefined) {
            access.requireReadScope(access.principal.owner);
          }
          const baseModel = await deps.metadata.active(targetOntology);
          const model = parsed.scenarioId
            ? await deps.scenarios.view(access, baseModel, parsed.scenarioId)
            : baseModel;
          // Enforce explicit object/interface read authorization on every evaluation (initial + live refresh)
          // so unauthorized callers get 403 up front and mid-stream `view_objects` revocation always terminates
          // deterministically with `PERMISSION_DENIED` instead of degrading silently to an empty heartbeat stream.
          const targetKind = model.interfaces.has(parsed.query.type) ? 'interface' : 'object';
          access.definition(model, targetKind, parsed.query.type);
          const concreteTypes = model.concreteTypes(parsed.query.type);
          if (!concreteTypes.some(type => access.canRead(model, type))) {
            throw new PermissionDenied(`Permission required: view_objects on ${parsed.query.type}`);
          }
          const result = await new Objects(deps.db, model, access).query(parsed.query);
          await deps.confirmReadAccess(access);
          if (deps.authorizeMemberRequest) {
            await deps.authorizeMemberRequest(req);
          }
          const commit = await latestCommitForScopes(deps.db, access, model.document.id);
          const securityTag = digest({
            release: model.release,
            fingerprint: principalScopeFingerprint(access, model.document.id, deps.db.sandboxEnabled),
            scopes: [...access.readableScopes].sort(),
          });
          return { model, access, items: result.items, commit, securityTag };
        },
        { memberAccess: Boolean(p.memberAccess), ontology: targetOntology },
      );

    // Perform initial authorization & query BEFORE sending HTTP 200 SSE headers so 400/403/404 are clean JSON errors.
    const initial = await evaluateSnapshot();

    const controller = new AbortController();
    let closed = false;
    let currentScopes: readonly string[] = [...initial.access.readableScopes];
    let lastCommit = initial.commit;
    let lastSecurityTag = initial.securityTag;

    const known = new Map<string, { revision: number; fingerprint: string; object: ObjectData }>();
    for (const item of initial.items) {
      known.set(objectKey(item), {
        revision: item.revision,
        fingerprint: objectFingerprint(item),
        object: item,
      });
    }

    let writeChain = Promise.resolve();
    const sendSse = (eventName: string, payload: Record<string, unknown>): Promise<void> => {
      const task = writeChain.then(async () => {
        if (closed || res.destroyed || res.writableEnded) return;
        const frame = `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`;
        if (!res.write(frame)) {
          await once(res, 'drain', { signal: controller.signal }).catch(() => {});
        }
      });
      writeChain = task.catch(() => {});
      return task;
    };

    let unregisterWake: (() => void) | undefined;
    let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
    let pollTimer: ReturnType<typeof setInterval> | undefined;

    const cleanup = () => {
      if (closed) return;
      closed = true;
      controller.abort();
      if (heartbeatTimer) {
        clearInterval(heartbeatTimer);
        heartbeatTimer = undefined;
      }
      if (pollTimer) {
        clearInterval(pollTimer);
        pollTimer = undefined;
      }
      unregisterWake?.();
      unregisterWake = undefined;
      if (!res.writableEnded && !res.destroyed) {
        res.end();
      }
    };

    let evaluating = false;
    let wakeQueued = false;

    const runRefreshCycle = async (forceReevaluate = false) => {
      if (closed) return;
      if (evaluating) {
        wakeQueued = true;
        return;
      }
      evaluating = true;
      try {
        do {
          wakeQueued = false;
          if (closed) return;
          try {
            const next = await evaluateSnapshot();
            if (closed) return;
            currentScopes = [...next.access.readableScopes];
            const commitChanged = next.commit !== lastCommit;
            const securityChanged = next.securityTag !== lastSecurityTag;
            if (!forceReevaluate && !commitChanged && !securityChanged && next.items.length === known.size) {
              // Fast check: verify no subtle mutation occurred even when commit_seq stayed equal (e.g. scenario edits).
              let identical = true;
              for (const item of next.items) {
                const prev = known.get(objectKey(item));
                if (!prev || prev.revision !== item.revision || prev.fingerprint !== objectFingerprint(item)) {
                  identical = false;
                  break;
                }
              }
              if (identical) continue;
            }
            lastCommit = next.commit;
            lastSecurityTag = next.securityTag;

            const nextMap = new Map<string, { revision: number; fingerprint: string; object: ObjectData }>();
            for (const item of next.items) {
              const key = objectKey(item);
              const fp = objectFingerprint(item);
              nextMap.set(key, { revision: item.revision, fingerprint: fp, object: item });
              const prev = known.get(key);
              if (!prev) {
                await sendSse('added', {
                  type: 'added',
                  commit: next.commit,
                  object: item,
                });
              } else if (prev.revision !== item.revision || prev.fingerprint !== fp) {
                await sendSse('modified', {
                  type: 'modified',
                  commit: next.commit,
                  object: item,
                  previousRevision: prev.revision,
                });
              }
            }
            for (const [key, prev] of known) {
              if (!nextMap.has(key)) {
                await sendSse('removed', {
                  type: 'removed',
                  commit: next.commit,
                  ref: prev.object.ref,
                  previousRevision: prev.revision,
                });
              }
            }
            known.clear();
            for (const [k, v] of nextMap) known.set(k, v);
          } catch (error) {
            if (closed) return;
            if (error instanceof PermissionDenied) {
              await sendSse('error', {
                type: 'error',
                code: 'PERMISSION_DENIED',
                message: 'Subscription authorization revoked',
              });
              cleanup();
              return;
            }
            await sendSse('error', {
              type: 'error',
              code: 'SUBSCRIPTION_ERROR',
              message: 'Subscription evaluation failed',
            });
            cleanup();
            return;
          }
        } while (wakeQueued && !closed);
      } finally {
        evaluating = false;
      }
    };

    if (res.destroyed || res.writableEnded || res.socket?.destroyed) return;

    let initialSent = false;
    let pendingWakeBeforeInitial = false;

    // Enforce connection limits BEFORE writing SSE headers so 429 is returned cleanly as JSON.
    unregisterWake = wakeHub.register({
      owner: p.owner,
      getScopes: () => currentScopes,
      wake: () => {
        if (!initialSent) {
          pendingWakeBeforeInitial = true;
          return;
        }
        void runRefreshCycle(false);
      },
      close: cleanup,
    });

    res.once('close', cleanup);
    res.once('error', cleanup);

    res.status(200);
    res.set({
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'private, no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no',
    });
    res.flushHeaders?.();

    await sendSse('initial', {
      type: 'initial',
      commit: initial.commit,
      ontology: initial.model.document.id,
      objectType: parsed.query.type,
      items: initial.items,
    });
    initialSent = true;
    if (closed) return;
    if (pendingWakeBeforeInitial) {
      pendingWakeBeforeInitial = false;
      void runRefreshCycle(false);
    }

    heartbeatTimer = setInterval(() => {
      if (closed) return;
      void sendSse('heartbeat', {
        type: 'heartbeat',
        commit: lastCommit,
        timestamp: new Date().toISOString(),
      });
    }, parsed.heartbeatMs);
    heartbeatTimer.unref();

    pollTimer = setInterval(() => {
      if (closed) return;
      void runRefreshCycle(false);
    }, parsed.pollIntervalMs);
    pollTimer.unref();
  });

  return wakeHub;
}
