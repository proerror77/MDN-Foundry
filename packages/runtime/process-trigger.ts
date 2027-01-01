import { z } from 'zod';
import { maxFanOutSchema, processRelatedPath, processRuleSchema } from './process-automation.js';

export const processTriggerSchema = z.strictObject({
  ruleId: z.uuid(),
  revision: z.number().int().positive(),
  sequence: z.string().regex(/^\d{1,19}$/),
  process: processRuleSchema,
  relatedPath: processRelatedPath.optional(),
  maxFanOut: maxFanOutSchema.optional(),
});
