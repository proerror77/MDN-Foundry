import { z } from 'zod';
import { Conflict, InvalidInput } from '../core/identity.js';

export const eventPageSchema = z.strictObject({
  version: z.literal(1),
  cursor: z.string().min(1).max(128).optional(),
});

type StreamKind = 'subscribe_changes' | 'watch_machinery_process' | 'inbound_listeners';

interface StreamEvent {
  eventId: string;
  eventType: string;
  payload: object;
  objectType?: string;
  objectId?: string;
}

/** Fetch the anchor in the same snapshot as the page. A stale anchor must never restart a consumer at the head. */
export async function readEventPage<Row extends { event_position: string }, Event extends StreamEvent>(
  streamKind: StreamKind, streamKey: string, limit: number, cursor: string | undefined,
  fetch: (fromInclusive: string, count: number) => Promise<Row[]>,
  project: (row: Row) => Event,
) {
  const prefix = `v1:${streamKind}:${streamKey}:`;
  const anchor = cursor?.slice(prefix.length);
  if (cursor !== undefined && (!cursor.startsWith(prefix) || !anchor || !/^(0|[1-9][0-9]{0,18})$/.test(anchor)
    || BigInt(anchor) > 9223372036854775807n)) {
    throw new InvalidInput('Invalid event cursor for this stream');
  }
  const rows = await fetch(anchor ?? '0', limit + (anchor ? 2 : 1));
  if (anchor !== undefined) {
    if (rows[0]?.event_position !== anchor) throw new Conflict('Event cursor anchor is no longer available');
    // The position alone cannot prove that the anchor belongs to a genuine source event.
    project(rows[0]);
    rows.shift();
  }
  const events = rows.slice(0, limit).map(row => ({
    ...project(row), cursor: prefix + row.event_position,
  }));
  return {
    schemaVersion: 'foundry_event_page.v1' as const,
    streamKind, streamKey, events,
    nextCursor: events.at(-1)?.cursor ?? cursor ?? '',
    hasMore: rows.length > limit,
  };
}
