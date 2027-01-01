import { z } from 'zod';
import { objectRefSchema } from '../ontology/schema.js';
import { asOfSchema } from './bitemporal.js';
import { orderSchema, predicateFields, predicateSchema, propertyPathSchema } from './query-filter.js';

const instant = z.iso.datetime({ offset: true });
const intervalOverlapSchema = z.strictObject({
  start: propertyPathSchema, end: propertyPathSchema,
  from: instant, until: instant, includeUnknown: z.boolean().optional(),
}).refine(input => Date.parse(input.from) < Date.parse(input.until), 'Expected a nonempty time window');

export const querySchema = z.strictObject({
  type: z.string(), where: z.record(z.string(), z.union([z.string(), z.number(), z.boolean(), z.null()])).default({}),
  filter: predicateSchema.optional(), orderBy: orderSchema.optional(), intervalOverlap: intervalOverlapSchema.optional(),
  asOf: asOfSchema.optional(),
  select: z.array(propertyPathSchema).max(30).optional(), limit: z.number().int().min(1).max(100).default(50), cursor: z.string().optional(),
  from: z.strictObject({ object: objectRefSchema, link: z.string(), as: z.string().optional() }).optional(),
});

export function queryFields(query: Pick<z.output<typeof querySchema>, 'where' | 'filter' | 'orderBy' | 'select' | 'intervalOverlap'>) {
  return [...new Set([...Object.keys(query.where ?? {}), ...predicateFields(query.filter),
    ...(query.orderBy ?? []).map(item => item.property), ...(query.select ?? []),
    ...(query.intervalOverlap ? [query.intervalOverlap.start, query.intervalOverlap.end] : [])])];
}
