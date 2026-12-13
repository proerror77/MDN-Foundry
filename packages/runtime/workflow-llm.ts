import { z } from 'zod';
import { allowsClassification, type Classification } from '../ontology/classification.js';
import type { AgentDriver, AgentTool } from './agent.js';
import type { ModelClearance } from './model-egress.js';

export const workflowModelIdentifierSchema = z.string().min(1).max(160).regex(/^[A-Za-z0-9_.:/-]+$/);
export const workflowModelRefSchema = z.strictObject({
  provider: workflowModelIdentifierSchema,
  name: workflowModelIdentifierSchema,
});
export const workflowLlmSchema = z.strictObject({
  model: workflowModelRefSchema,
  systemPrompt: z.string().refine(prompt => prompt.trim().length > 0, 'System prompt must contain text'),
  noToolReminder: z.string().regex(/\S/, 'No-tool reminder must contain text').optional(),
});
export const workflowLlmOverrideSchema = z.strictObject({
  model: workflowModelRefSchema.optional(),
  systemPrompt: z.string().refine(prompt => prompt.trim().length > 0, 'System prompt must contain text').optional(),
  noToolReminder: z.union([
    z.string().regex(/\S/, 'No-tool reminder must contain text'),
    z.null(),
  ]).optional(),
});

export type WorkflowLlm = z.output<typeof workflowLlmSchema>;
export type WorkflowLlmOverride = z.output<typeof workflowLlmOverrideSchema>;
export type WorkflowLlmDriverConfiguration = WorkflowLlm & {
  workflow: { id: string; revision: number; step: string };
};
export interface WorkflowLlmDriverUsage {
  inputTokens?: number;
  outputTokens?: number;
  totalTokens?: number;
  costUsd?: number;
  turns?: number;
}
export interface WorkflowLlmDriverRunResult {
  usage?: WorkflowLlmDriverUsage;
}

export interface WorkflowLlmDriver extends AgentDriver {
  readonly supportedModels?: readonly WorkflowLlm['model'][];
  run(...args: [...Parameters<AgentDriver['run']>, configuration?: WorkflowLlmDriverConfiguration]): Promise<void | WorkflowLlmDriverRunResult>;
  /** Installed drivers must call authorizeSend immediately before every provider turn or retry. */
  runConfigured?(prompt: string, tools: ReadonlyMap<string, AgentTool>, signal: AbortSignal,
    configuration: WorkflowLlmDriverConfiguration, authorizeSend: () => Promise<void>): Promise<void | WorkflowLlmDriverRunResult>;
}

export function configuredDriver(driver?: WorkflowLlmDriver) {
  return typeof driver?.runConfigured === 'function' ? driver as WorkflowLlmDriver & {
    runConfigured: NonNullable<WorkflowLlmDriver['runConfigured']>;
  } : undefined;
}

export const workflowLlmDigestSchema = z.string().regex(/^[a-f0-9]{64}$/);

/** Evaluate current, independently resolved clearance and installed driver declarations. */
export function validateWorkflowLlmModel(model: WorkflowLlm['model'], context: {
  owner: string;
  requiredClassification: Classification;
  clearance?: ModelClearance;
  driver?: Pick<WorkflowLlmDriver, 'supportedModels'>;
}): { allowed: true } | { allowed: false; reason: 'model_clearance_denied' | 'model_unsupported' } {
  const { clearance, owner, requiredClassification, driver } = context;
  if (clearance?.active !== true || clearance.owner !== owner || clearance.provider !== model.provider
    || clearance.model !== model.name || !allowsClassification(clearance.clearance, requiredClassification))
    return { allowed: false, reason: 'model_clearance_denied' };
  if (!driver?.supportedModels?.some(supported => supported.provider === model.provider && supported.name === model.name))
    return { allowed: false, reason: 'model_unsupported' };
  return { allowed: true };
}
