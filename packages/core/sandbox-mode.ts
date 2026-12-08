import { foundryEnv } from './env-compat.js';

interface SandboxConfiguration {
  FOUNDRY_AUTH_MODE?: string;
  FOUNDRY_AGENT_SANDBOX_ENABLED?: string;
  MDN_FOUNDRY_AUTH_MODE?: string;
  MDN_FOUNDRY_AGENT_SANDBOX_ENABLED?: string;
  EIGOS_AUTH_MODE?: string;
  EIGOS_AGENT_SANDBOX_ENABLED?: string;
  HOST?: string;
  NODE_ENV?: string;
}

/** Sandbox capabilities are available only in an explicitly enabled loopback development runtime. */
export function developmentSandboxEnabled(config: SandboxConfiguration = process.env): boolean {
  const env = config as Record<string, string | undefined>;
  return foundryEnv('AGENT_SANDBOX_ENABLED', env) === 'true' && foundryEnv('AUTH_MODE', env) === 'development'
    && config.NODE_ENV !== 'production' && ['127.0.0.1', 'localhost'].includes(config.HOST ?? '127.0.0.1');
}
