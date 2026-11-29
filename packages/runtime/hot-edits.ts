import { AsyncLocalStorage } from 'node:async_hooks';
import { recordOperationEvent } from '../core/operation-timing.js';
import type { ObjectRef } from '../ontology/schema.js';
import type { Access } from './access.js';
import type { Sql } from './database.js';

export type PriorEdits = Map<string, { digest: string; result: ObjectRef }>;
export type HotEdit = {
  requestId: string;
  access: Access;
  signal: AbortSignal;
  fields: string[];
  revision: number;
  buffered: boolean;
  /** True when every edited field carries `expectedProperties` so `Objects.edit` advances from `old.revision >= revision`. */
  fieldCas?: boolean;
  verify(client: Sql): Promise<void>;
  run(client?: Sql, prior?: PriorEdits): Promise<ObjectRef>;
};
type Pending = HotEdit & { batch: Batch; resolve(value: ObjectRef): void; reject(error: unknown): void; begin(): void };
type Batch = (items: readonly HotEdit[]) => Promise<ObjectRef[]>;

/** Let synchronous arrivals share the next event-loop turn, then drain bounded commits by object. */
export class HotEdits {
  private readonly lanes = new Map<string, Pending[]>();

  submit(key: string, edit: HotEdit, batch: Batch): Promise<ObjectRef> {
    const existing = this.lanes.get(key), lane = existing ?? [];
    const context = AsyncLocalStorage.snapshot();
    const result = new Promise<ObjectRef>((resolve, reject) => {
      edit.signal.throwIfAborted();
      const abort = () => {
        const index = lane.indexOf(item);
        if (index >= 0) lane.splice(index,1);
        reject(edit.signal.reason);
      };
      const item: Pending = { ...edit, batch, resolve, reject, verify: client => context(edit.verify,client),
        run: (client, prior) => context(edit.run,client,prior), begin: () => edit.signal.removeEventListener('abort',abort) };
      lane.push(item);
      edit.signal.addEventListener('abort',abort,{once:true});
    });
    if (!existing && lane.length) {
      this.lanes.set(key,lane);
      setImmediate(() => { void this.drain(key,lane); });
    }
    return result;
  }

  private async drain(key: string, lane: Pending[]) {
    while (lane.length) {
      const first = lane.shift()!;
      const group = [first];
      const fields = new Set(first.fields);
      const seenRequests = new Map<string, number>([[first.requestId, first.revision]]);
      let expectedNextRevision = first.revision + 1;
      while (lane.length && group.length < 32) {
        const next = lane[0]!;
        const priorRevision = seenRequests.get(next.requestId);
        if (priorRevision !== undefined) {
          if (next.revision !== priorRevision) break;
          group.push(lane.shift()!);
          continue;
        }
        const overlapsField = next.fields.some(field => fields.has(field));
        if (next.fieldCas) {
          if (next.revision > expectedNextRevision) break;
          if (overlapsField && next.revision !== expectedNextRevision) break;
        } else if (next.revision !== expectedNextRevision) {
          break;
        }
        group.push(lane.shift()!);
        for (const field of next.fields) fields.add(field);
        seenRequests.set(next.requestId, next.revision);
        expectedNextRevision = Math.max(expectedNextRevision, next.revision) + 1;
      }
      for (const item of group) item.begin();
      if (group.length > 1) {
        try {
          const results = await group[0]!.batch(group);
          group.forEach((item, index) => item.resolve(results[index]!));
          recordOperationEvent('hot_edit_batch', { requests: group.length });
          continue;
        } catch {
          // The transaction rolled back. Recheck each original request and deliver its own outcome.
        }
      }
      for (const item of group) {
        try { item.resolve(await item.run()); } catch (error) { item.reject(error); }
      }
    }
    this.lanes.delete(key);
  }
}
