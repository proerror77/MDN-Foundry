import {
  allowsClassification, classificationSchema, combineClassification, internalClassification, type Classification,
} from './classification.js';

export const mcpClassificationKey = 'mdn.foundry/classification';
export const classificationHeader = 'mdn-classification';

export const resultClassificationSchema = classificationSchema.extend({
  compartments: classificationSchema.shape.compartments.removeDefault().refine(
    tags => tags.every((tag, i) => i === 0 || tags[i - 1]! < tag),
  ),
});

export function requestClassification(observations: readonly Classification[], cap?: Classification, measurable = true) {
  if (!measurable) return undefined;
  const initial = cap?.sensitivity === 'PUBLIC' ? undefined : internalClassification;
  const label = combineClassification(initial, ...observations);
  if (cap && !allowsClassification(cap, label)) return undefined;
  // A union of individually valid reads can exceed the wire limit.
  return resultClassificationSchema.safeParse(label).data;
}
