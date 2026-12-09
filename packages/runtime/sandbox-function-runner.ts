import { createHash } from 'node:crypto';
import { stripTypeScriptTypes } from 'node:module';
import vm from 'node:vm';
import {
  getQuickJS,
  type QuickJSContext,
  type QuickJSDeferredPromise,
  type QuickJSHandle,
} from 'quickjs-emscripten';
import { z } from 'zod';
import { Conflict, FunctionFailed, InvalidInput, NotFound, PermissionDenied, ResourceExhausted } from '../core/identity.js';

export const SAFE_FUNCTION_NAME_RE = /^[A-Za-z][A-Za-z0-9_]{0,79}$/;
export const SANDBOX_TIMEOUT_MS = 250;
export const RUNTIME_SANDBOX_DEFAULT_TIMEOUT_MS = 1_000;
export const RUNTIME_SANDBOX_MAX_TIMEOUT_MS = 5_000;
export const MAX_FUNCTION_SOURCE_BYTES = 32_768;
const MAX_SANDBOX_MEMORY_BYTES = 16 * 1024 * 1024;
const MAX_SANDBOX_STACK_BYTES = 512 * 1024;
const MAX_SANDBOX_OUTPUT_BYTES = 1024 * 1024;
const DEFAULT_MAX_COMPUTE_CALLS = 8;

export const functionSandboxTestCaseSchema = z.strictObject({
  name: z.string().min(1).max(120),
  input: z.unknown(),
  expectedOutput: z.unknown(),
  mockCompute: z.record(z.string(), z.unknown()).optional(),
});

export const functionSandboxTestSchema = z.strictObject({
  name: z.string().regex(SAFE_FUNCTION_NAME_RE, '函数名必须以字母开头，仅含字母、数字或下划线（≤ 80 字符）。'),
  kind: z.enum(['row_transform', 'query_function']).default('row_transform'),
  language: z.enum(['typescript', 'javascript']).default('javascript'),
  source: z
    .string()
    .min(1, '函数源码不能为空。')
    .refine((val) => Buffer.byteLength(val, 'utf8') <= MAX_FUNCTION_SOURCE_BYTES, '函数源码不能超过 32KB。'),
  testCases: z
    .array(functionSandboxTestCaseSchema)
    .min(1, '至少需要提供 1 条单元测试用例。')
    .max(20, '单次最多支持 20 条单元测试用例。'),
});

export interface FunctionSandboxDiagnostic {
  stage: 'security' | 'compile' | 'runtime' | 'assertion';
  testName?: string;
  error: string;
  actual?: unknown;
  expected?: unknown;
}

export interface FunctionSandboxResult {
  ok: boolean;
  compiled: boolean;
  securityRejected?: boolean;
  passedCount: number;
  failedCount: number;
  totalCount: number;
  diagnostics: FunctionSandboxDiagnostic[];
  sourceDigest: string;
}

export const DISALLOWED_SANDBOX_PATTERNS: readonly { pattern: RegExp; label: string }[] = [
  { pattern: /\bprocess\b/, label: 'process' },
  { pattern: /\brequire\b/, label: 'require' },
  { pattern: /\bimport\s*(?:\(|[\w*{'"`])/, label: 'import' },
  { pattern: /['"`]node:/, label: 'node:* import' },
  {
    pattern: /\b(?:fs|child_process|worker_threads|vm|os|net|http|https|dgram|tls|dns|cluster|module)\b/,
    label: 'Node built-in module identifier',
  },
  { pattern: /\b(?:fetch|XMLHttpRequest|WebSocket|EventSource)\b/, label: 'network global' },
  { pattern: /\b(?:globalThis|global|self|window)\b/, label: 'global scope access' },
  { pattern: /\b(?:Function|eval|AsyncFunction|GeneratorFunction)\b/, label: 'dynamic code evaluation (Function/eval)' },
  { pattern: /\b(?:constructor|__proto__|prototype|Reflect|Proxy)\b/, label: 'prototype/metaprogramming escape' },
  {
    pattern:
      /\b(?:setTimeout|setInterval|setImmediate|queueMicrotask|Buffer|WebAssembly|SharedArrayBuffer|Atomics|Deno|Bun|Worker)\b/,
    label: 'host runtime primitive',
  },
];

function canonicalizeJson(value: unknown): string {
  const normalize = (item: unknown): unknown => {
    if (Array.isArray(item)) return item.map(normalize);
    if (item && typeof item === 'object') {
      const record = item as Record<string, unknown>;
      const sorted: Record<string, unknown> = {};
      for (const key of Object.keys(record).sort()) {
        const val = record[key];
        if (val !== undefined) {
          sorted[key] = normalize(val);
        }
      }
      return sorted;
    }
    return item;
  };
  return JSON.stringify(normalize(value));
}

function stripCommentsPreserveLines(source: string): string {
  return source
    .replace(/\/\*[\s\S]*?\*\//g, ' ')
    .replace(/(^|[^:\\])\/\/[^\n]*/g, '$1 ');
}

export function computeFunctionSourceDigest(source: string): string {
  return createHash('sha256').update(source, 'utf8').digest('hex');
}

export function checkFunctionSourceSafety(source: string): string[] {
  const violations: string[] = [];
  const stripped = stripCommentsPreserveLines(source);
  for (const rule of DISALLOWED_SANDBOX_PATTERNS) {
    if (rule.pattern.test(stripped)) {
      violations.push(`禁止在沙箱函数中使用受限标识符或全局能力：${rule.label}`);
    }
  }
  return violations;
}

export function normalizeSandboxEntrySource(rawSource: string, language: 'typescript' | 'javascript'): string {
  let code = rawSource;
  if (language === 'typescript') {
    code = stripTypeScriptTypes(code, { mode: 'strip' });
  }
  code = code
    .replace(/^\s*export\s+default\s+async\s+function\b/gm, 'async function')
    .replace(/^\s*export\s+async\s+function\b/gm, 'async function')
    .replace(/^\s*export\s+default\s+function\b/gm, 'function')
    .replace(/^\s*export\s+function\b/gm, 'function')
    .replace(/^\s*export\s+(?:const|let|var)\b/gm, 'const');
  return code;
}

function buildEntryResolverScript(name: string, runnableSource: string): string {
  if (!SAFE_FUNCTION_NAME_RE.test(name)) {
    throw new InvalidInput(`Invalid sandbox function name: "${name}"`);
  }
  return `
    (function () {
      'use strict';
      ${runnableSource}
      if (typeof ${name} === 'function') return ${name};
      if (typeof transform === 'function') return transform;
      if (typeof run === 'function') return run;
      if (typeof handler === 'function') return handler;
      if (typeof main === 'function') return main;
      return null;
    })();
  `;
}

/**
 * Synchronous isolated pure-function compilation and unit test harness executed inside
 * a clean null-prototype `node:vm` context with `codeGeneration: { strings: false, wasm: false }`
 * and a hard 250ms per-test CPU timeout. Zero host I/O, zero network, zero production writes.
 */
export function runIsolatedFunctionSandbox(rawInput: z.output<typeof functionSandboxTestSchema>): FunctionSandboxResult {
  const { name, language, source, testCases } = rawInput;
  const sourceDigest = computeFunctionSourceDigest(source);
  const totalCount = testCases.length;

  const violations = checkFunctionSourceSafety(source);
  if (violations.length > 0) {
    return {
      ok: false,
      compiled: false,
      securityRejected: true,
      passedCount: 0,
      failedCount: totalCount,
      totalCount,
      diagnostics: violations.map((error) => ({ stage: 'security', error })),
      sourceDigest,
    };
  }

  let runnableSource: string;
  try {
    runnableSource = normalizeSandboxEntrySource(source, language);
  } catch (error) {
    return {
      ok: false,
      compiled: false,
      passedCount: 0,
      failedCount: totalCount,
      totalCount,
      diagnostics: [
        {
          stage: 'compile',
          error: `TypeScript/JavaScript 语法转译失败：${error instanceof Error ? error.message : String(error)}`,
        },
      ],
      sourceDigest,
    };
  }

  const sandbox = Object.create(null) as Record<string, unknown>;
  const context = vm.createContext(sandbox, {
    codeGeneration: { strings: false, wasm: false },
  });

  try {
    vm.runInContext(
      `'use strict';
       Object.freeze(Object.prototype);
       Object.freeze(Array.prototype);
       Object.freeze(Function.prototype);
       Object.freeze(String.prototype);
       Object.freeze(Number.prototype);`,
      context,
      { timeout: 100, breakOnSigint: true },
    );
  } catch {
    // Best-effort prototype freeze inside fresh VM realm
  }

  const entryWrapper = buildEntryResolverScript(name, runnableSource);

  try {
    const script = new vm.Script(entryWrapper, { filename: `${name}.sandbox.js` });
    const entry = script.runInContext(context, { timeout: SANDBOX_TIMEOUT_MS, breakOnSigint: true });
    if (typeof entry !== 'function') {
      return {
        ok: false,
        compiled: false,
        passedCount: 0,
        failedCount: totalCount,
        totalCount,
        diagnostics: [
          {
            stage: 'compile',
            error: `未找到可调用入口函数：请定义 function ${name}(input) 或 function transform(row)。`,
          },
        ],
        sourceDigest,
      };
    }
    sandbox.__aifde_entry__ = entry;
  } catch (error) {
    return {
      ok: false,
      compiled: false,
      passedCount: 0,
      failedCount: totalCount,
      totalCount,
      diagnostics: [
        {
          stage: 'compile',
          error: error instanceof Error ? error.message : String(error),
        },
      ],
      sourceDigest,
    };
  }

  const diagnostics: FunctionSandboxDiagnostic[] = [];
  let passedCount = 0;
  let failedCount = 0;
  const invokeScript = new vm.Script(
    `JSON.stringify(__aifde_entry__(JSON.parse(__aifde_input_json__)))`,
    { filename: `${name}.test.js` },
  );

  for (const tc of testCases) {
    let serializedInput: string;
    try {
      serializedInput = JSON.stringify(tc.input === undefined ? null : tc.input);
    } catch (error) {
      failedCount += 1;
      diagnostics.push({
        stage: 'runtime',
        testName: tc.name,
        error: `测试用例输入无法序列化为 JSON：${error instanceof Error ? error.message : String(error)}`,
        expected: tc.expectedOutput,
      });
      continue;
    }

    sandbox.__aifde_input_json__ = serializedInput;
    try {
      const outputJson = invokeScript.runInContext(context, {
        timeout: SANDBOX_TIMEOUT_MS,
        breakOnSigint: true,
      });
      if (typeof outputJson !== 'string') {
        failedCount += 1;
        diagnostics.push({
          stage: 'assertion',
          testName: tc.name,
          error: `用例「${tc.name}」返回了 undefined 或非 JSON 值。`,
          actual: null,
          expected: tc.expectedOutput,
        });
        continue;
      }
      const actual = JSON.parse(outputJson) as unknown;
      const expectedCanonical = canonicalizeJson(tc.expectedOutput === undefined ? null : tc.expectedOutput);
      const actualCanonical = canonicalizeJson(actual);
      if (actualCanonical === expectedCanonical) {
        passedCount += 1;
      } else {
        failedCount += 1;
        diagnostics.push({
          stage: 'assertion',
          testName: tc.name,
          error: `用例「${tc.name}」输出不匹配：期望 ${expectedCanonical}，实际 ${actualCanonical}`,
          actual,
          expected: tc.expectedOutput,
        });
      }
    } catch (error) {
      failedCount += 1;
      diagnostics.push({
        stage: 'runtime',
        testName: tc.name,
        error: error instanceof Error ? error.message : String(error),
        expected: tc.expectedOutput,
      });
    }
  }

  return {
    ok: failedCount === 0,
    compiled: true,
    passedCount,
    failedCount,
    totalCount,
    diagnostics,
    sourceDigest,
  };
}

let cachedQuickJsPromise: ReturnType<typeof getQuickJS> | undefined;
function loadQuickJs() {
  cachedQuickJsPromise ??= getQuickJS();
  return cachedQuickJsPromise;
}

function extractQuickJsError(vmCtx: QuickJSContext, handle: QuickJSHandle): string {
  let dumped: unknown;
  try {
    dumped = vmCtx.dump(handle);
  } finally {
    if (handle.alive) handle.dispose();
  }
  if (dumped instanceof Error) return dumped.message;
  if (dumped && typeof dumped === 'object' && 'message' in dumped) {
    return String((dumped as { message: unknown }).message);
  }
  return typeof dumped === 'string' && dumped ? dumped : 'Sandboxed function failed';
}

export type SandboxedComputeInvoker = (
  arg0: unknown,
  arg1?: unknown,
  arg2?: unknown,
) => Promise<unknown>;

export interface ExecuteSandboxedFunctionOptions {
  name: string;
  language: 'typescript' | 'javascript';
  source: string;
  expectedSourceDigest: string;
  input: unknown;
  signal?: AbortSignal;
  timeoutMs?: number;
  computeInvoke?: SandboxedComputeInvoker;
  maxComputeCalls?: number;
}

/**
 * Executes a digest-verified JS/TS Function component inside an isolated QuickJS WebAssembly
 * sandbox with strict static safety checks, memory/stack/CPU-timeout limits, and a JSON-only
 * boundary (zero host prototype or Node API exposure). Optionally exposes a governed async
 * `context.compute.invoke(...)` bridge.
 */
export async function executeSandboxedFunction(options: ExecuteSandboxedFunctionOptions): Promise<unknown> {
  const { name, language, source, expectedSourceDigest, input, signal, computeInvoke } = options;
  if (!SAFE_FUNCTION_NAME_RE.test(name)) {
    throw new InvalidInput(`Invalid sandbox function name: "${name}"`);
  }
  if (Buffer.byteLength(source, 'utf8') > MAX_FUNCTION_SOURCE_BYTES) {
    throw new InvalidInput(`Function source exceeds maximum allowed size (${MAX_FUNCTION_SOURCE_BYTES} bytes)`);
  }

  // Fail-closed integrity check against stored digest BEFORE parsing or executing
  const actualDigest = computeFunctionSourceDigest(source);
  if (actualDigest !== expectedSourceDigest.toLowerCase()) {
    throw new Conflict(
      `Function "${name}" digest verification failed: expected ${expectedSourceDigest.toLowerCase()}, computed ${actualDigest}`,
    );
  }

  // Fail-closed static safety check BEFORE entering sandbox
  const violations = checkFunctionSourceSafety(source);
  if (violations.length > 0) {
    throw new PermissionDenied(violations[0]!);
  }

  let runnableSource: string;
  try {
    runnableSource = normalizeSandboxEntrySource(source, language);
  } catch (error) {
    throw new FunctionFailed(
      `Function "${name}" failed TypeScript/JavaScript transpilation: ${error instanceof Error ? error.message : String(error)}`,
      'compile',
      { cause: error },
    );
  }

  let serializedInput: string;
  try {
    serializedInput = JSON.stringify(input === undefined ? null : input);
  } catch (error) {
    throw new InvalidInput(
      `Function "${name}" input cannot be serialized to JSON: ${error instanceof Error ? error.message : String(error)}`,
    );
  }

  const cpuTimeoutMs = Math.max(
    50,
    Math.min(RUNTIME_SANDBOX_MAX_TIMEOUT_MS, Math.trunc(options.timeoutMs ?? RUNTIME_SANDBOX_DEFAULT_TIMEOUT_MS)),
  );
  const maxComputeCalls = Math.max(1, Math.min(32, options.maxComputeCalls ?? DEFAULT_MAX_COMPUTE_CALLS));

  signal?.throwIfAborted();

  const QuickJS = await loadQuickJs();
  const runtime = QuickJS.newRuntime();
  runtime.setMemoryLimit(MAX_SANDBOX_MEMORY_BYTES);
  runtime.setMaxStackSize(MAX_SANDBOX_STACK_BYTES);

  let cpuBudgetUsedMs = 0;
  let stepStartedAt = Date.now();
  let timedOut = false;

  runtime.setInterruptHandler(() => {
    if (signal?.aborted) return true;
    const elapsed = cpuBudgetUsedMs + (Date.now() - stepStartedAt);
    if (elapsed >= cpuTimeoutMs) {
      timedOut = true;
      return true;
    }
    return false;
  });

  const vmCtx = runtime.newContext();
  const handles: QuickJSHandle[] = [];
  const track = (handle: QuickJSHandle) => {
    handles.push(handle);
    return handle;
  };
  const pendingCompute = new Map<
    number,
    { deferred: QuickJSDeferredPromise; promise: Promise<void> }
  >();
  let computeCallCount = 0;
  let computeSeq = 0;
  let lastComputeGovernanceError: Error | undefined;
  let disposed = false;

  const disposeAll = () => {
    if (disposed) return;
    disposed = true;
    runtime.removeInterruptHandler();
    for (const item of pendingCompute.values()) {
      item.deferred.dispose();
    }
    pendingCompute.clear();
    for (let i = handles.length - 1; i >= 0; i--) {
      const h = handles[i]!;
      if (h.alive) h.dispose();
    }
    handles.length = 0;
    vmCtx.dispose();
    try {
      let guard = 0;
      while (runtime.hasPendingJob() && guard++ < 256) {
        const job = runtime.executePendingJobs(1);
        if (job.error) job.error.dispose();
      }
    } catch {
      // Ignore orphaned job cleanup failures
    }
    runtime.dispose();
  };

  try {
    const jsonObj = track(vmCtx.getProp(vmCtx.global, 'JSON'));
    const jsonStringify = track(vmCtx.getProp(jsonObj, 'stringify'));
    const jsonParse = track(vmCtx.getProp(jsonObj, 'parse'));
    const objectCtor = track(vmCtx.getProp(vmCtx.global, 'Object'));
    const objectFreeze = track(vmCtx.getProp(objectCtor, 'freeze'));
    const promiseCtor = track(vmCtx.getProp(vmCtx.global, 'Promise'));
    const promiseResolve = track(vmCtx.getProp(promiseCtor, 'resolve'));

    const serializeHandle = (handle: QuickJSHandle | undefined): string => {
      if (!handle) return 'null';
      const strRes = vmCtx.callFunction(jsonStringify, jsonObj, handle);
      if (strRes.error) {
        throw new Error(extractQuickJsError(vmCtx, strRes.error));
      }
      try {
        if (vmCtx.typeof(strRes.value) !== 'string') return 'null';
        return vmCtx.getString(strRes.value);
      } finally {
        strRes.value.dispose();
      }
    };

    // Build frozen guest context with optional governed JSON-boundary compute bridge
    const guestContext = track(vmCtx.newObject());
    if (computeInvoke) {
      const computeObj = track(vmCtx.newObject());
      const invokeFn = track(
        vmCtx.newFunction('invoke', (arg0, arg1, arg2) => {
          if (++computeCallCount > maxComputeCalls) {
            throw new Error(`Function "${name}" exceeded maximum compute.invoke calls (${maxComputeCalls})`);
          }
          const raw0 = arg0 ? JSON.parse(serializeHandle(arg0)) : undefined;
          const raw1 = arg1 && vmCtx.typeof(arg1) !== 'undefined' ? JSON.parse(serializeHandle(arg1)) : undefined;
          const raw2 = arg2 && vmCtx.typeof(arg2) !== 'undefined' ? JSON.parse(serializeHandle(arg2)) : undefined;

          const callId = ++computeSeq;
          const deferred = vmCtx.newPromise();
          const hostPromise = Promise.resolve()
            .then(() => computeInvoke(raw0, raw1, raw2))
            .then(
              (result) => {
                if (disposed || !pendingCompute.has(callId)) return;
                pendingCompute.delete(callId);
                const resultJson = JSON.stringify(result === undefined ? null : result);
                if (Buffer.byteLength(resultJson, 'utf8') > MAX_SANDBOX_OUTPUT_BYTES) {
                  vmCtx.newError('Compute invocation response exceeded sandbox byte budget').consume(errH => {
                    deferred.reject(errH);
                  });
                  return;
                }
                vmCtx.newString(resultJson).consume(strH => {
                  const parsed = vmCtx.callFunction(jsonParse, jsonObj, strH);
                  if (parsed.error) {
                    deferred.reject(parsed.error);
                    parsed.error.dispose();
                  } else {
                    deferred.resolve(parsed.value);
                    parsed.value.dispose();
                  }
                });
              },
              (err) => {
                if (disposed || !pendingCompute.has(callId)) return;
                pendingCompute.delete(callId);
                if (
                  err instanceof PermissionDenied
                  || err instanceof Conflict
                  || err instanceof InvalidInput
                  || err instanceof NotFound
                ) {
                  lastComputeGovernanceError = err;
                }
                const msg = err instanceof Error ? err.message : String(err);
                const errObj = vmCtx.newError(msg.slice(0, 500));
                if (err instanceof Error && err.name) {
                  vmCtx.newString(err.name).consume(nameH => vmCtx.setProp(errObj, 'name', nameH));
                }
                deferred.reject(errObj);
                errObj.dispose();
              },
            );
          pendingCompute.set(callId, { deferred, promise: hostPromise });
          return deferred.handle;
        }),
      );
      vmCtx.setProp(computeObj, 'invoke', invokeFn);
      const frozenCompute = vmCtx.callFunction(objectFreeze, objectCtor, computeObj);
      if (frozenCompute.error) {
        throw new FunctionFailed(extractQuickJsError(vmCtx, frozenCompute.error), 'runtime');
      }
      frozenCompute.value.dispose();
      vmCtx.setProp(guestContext, 'compute', computeObj);
    }
    const frozenContext = vmCtx.callFunction(objectFreeze, objectCtor, guestContext);
    if (frozenContext.error) {
      throw new FunctionFailed(extractQuickJsError(vmCtx, frozenContext.error), 'runtime');
    }
    frozenContext.value.dispose();

    // Freeze core prototypes inside QuickJS realm
    stepStartedAt = Date.now();
    const freezeProtos = vmCtx.evalCode(
      `'use strict';
       Object.freeze(Object.prototype);
       Object.freeze(Array.prototype);
       Object.freeze(Function.prototype);
       Object.freeze(String.prototype);
       Object.freeze(Number.prototype);`,
      'sandbox-init.js',
    );
    cpuBudgetUsedMs += Date.now() - stepStartedAt;
    if (freezeProtos.error) {
      freezeProtos.error.dispose();
    } else {
      freezeProtos.value.dispose();
    }

    // Compile entry function
    stepStartedAt = Date.now();
    const evaluated = vmCtx.evalCode(buildEntryResolverScript(name, runnableSource), `${name}.sandbox.js`);
    cpuBudgetUsedMs += Date.now() - stepStartedAt;
    if (evaluated.error) {
      const msg = extractQuickJsError(vmCtx, evaluated.error);
      if (timedOut) {
        throw new ResourceExhausted(`Function "${name}" timed out after ${cpuTimeoutMs}ms`, 'deadline');
      }
      throw new FunctionFailed(`Function "${name}" compile error: ${msg}`, 'compile');
    }
    const entryFn = track(evaluated.value);
    if (vmCtx.typeof(entryFn) !== 'function') {
      throw new FunctionFailed(
        `Function "${name}" has no callable entry point (expected function ${name}, transform, run, handler, or main)`,
        'compile',
      );
    }

    // Parse input inside QuickJS realm
    const inputHandle = vmCtx.newString(serializedInput).consume(strH => {
      const parsed = vmCtx.callFunction(jsonParse, jsonObj, strH);
      if (parsed.error) {
        throw new InvalidInput(`Failed to parse function input inside sandbox: ${extractQuickJsError(vmCtx, parsed.error)}`);
      }
      return parsed.value;
    });
    track(inputHandle);

    // Invoke function and normalize result into a QuickJS Promise
    stepStartedAt = Date.now();
    const callOutcome = vmCtx.callFunction(entryFn, vmCtx.undefined, inputHandle, guestContext);
    cpuBudgetUsedMs += Date.now() - stepStartedAt;
    if (callOutcome.error) {
      const msg = extractQuickJsError(vmCtx, callOutcome.error);
      if (timedOut) {
        throw new ResourceExhausted(`Function "${name}" timed out after ${cpuTimeoutMs}ms`, 'deadline');
      }
      throw new FunctionFailed(`Function "${name}" failed: ${msg}`, 'runtime');
    }
    const wrapped = vmCtx.callFunction(promiseResolve, promiseCtor, callOutcome.value);
    callOutcome.value.dispose();
    if (wrapped.error) {
      throw new FunctionFailed(extractQuickJsError(vmCtx, wrapped.error), 'runtime');
    }
    const resultPromise = track(wrapped.value);

    // Event loop: pump QuickJS jobs and await any governed host compute promises
    for (;;) {
      signal?.throwIfAborted();
      stepStartedAt = Date.now();
      const jobs = runtime.executePendingJobs();
      cpuBudgetUsedMs += Date.now() - stepStartedAt;
      if (jobs.error) {
        const msg = extractQuickJsError(vmCtx, jobs.error);
        if (timedOut) {
          throw new ResourceExhausted(`Function "${name}" timed out after ${cpuTimeoutMs}ms`, 'deadline');
        }
        throw new FunctionFailed(`Function "${name}" failed: ${msg}`, 'runtime');
      }

      const state = vmCtx.getPromiseState(resultPromise);
      if (state.type === 'rejected') {
        const msg = extractQuickJsError(vmCtx, state.error);
        if (timedOut) {
          throw new ResourceExhausted(`Function "${name}" timed out after ${cpuTimeoutMs}ms`, 'deadline');
        }
        if (lastComputeGovernanceError && msg.includes(lastComputeGovernanceError.message.slice(0, 120))) {
          throw lastComputeGovernanceError;
        }
        throw new FunctionFailed(`Function "${name}" failed: ${msg}`, 'runtime');
      }
      if (state.type === 'fulfilled') {
        let outputJson: string;
        try {
          const strOutcome = vmCtx.callFunction(jsonStringify, jsonObj, state.value);
          if (strOutcome.error) {
            throw new FunctionFailed(
              `Function "${name}" returned a non-serializable value: ${extractQuickJsError(vmCtx, strOutcome.error)}`,
              'contract',
            );
          }
          try {
            if (vmCtx.typeof(strOutcome.value) !== 'string') {
              throw new FunctionFailed(`Function "${name}" returned undefined or non-JSON value`, 'contract');
            }
            outputJson = vmCtx.getString(strOutcome.value);
          } finally {
            strOutcome.value.dispose();
          }
        } finally {
          if (!state.notAPromise && state.value.alive) state.value.dispose();
        }
        if (Buffer.byteLength(outputJson, 'utf8') > MAX_SANDBOX_OUTPUT_BYTES) {
          throw new ResourceExhausted(
            `Function "${name}" output exceeded maximum ${MAX_SANDBOX_OUTPUT_BYTES} bytes`,
            'output',
          );
        }
        return JSON.parse(outputJson) as unknown;
      }

      // Promise is still pending
      if (pendingCompute.size === 0) {
        throw new FunctionFailed(
          `Function "${name}" returned an unsettled Promise with no pending governed compute operations`,
          'runtime',
        );
      }
      // Wait for at least one in-flight compute call to settle (or abort signal)
      if (signal) {
        let onAbort: (() => void) | undefined;
        try {
          await Promise.race([
            ...[...pendingCompute.values()].map(item => item.promise),
            new Promise<never>((_resolve, reject) => {
              onAbort = () => reject(signal.reason ?? new Error('Aborted'));
              signal.addEventListener('abort', onAbort, { once: true });
            }),
          ]);
        } finally {
          if (onAbort) signal.removeEventListener('abort', onAbort);
        }
      } else {
        await Promise.race([...pendingCompute.values()].map(item => item.promise));
      }
    }
  } finally {
    disposeAll();
  }
}

/**
 * Async unit-test verification harness using QuickJS WASM sandbox so BOTH sync and async
 * FDE functions (including those using `context.compute.invoke` with per-test `mockCompute`)
 * can be verified cleanly with zero host I/O before registration.
 */
export async function verifyFunctionInQuickJsSandbox(
  rawInput: z.output<typeof functionSandboxTestSchema>,
  options?: { timeoutMs?: number },
): Promise<FunctionSandboxResult> {
  const { name, language, source, testCases } = rawInput;
  const sourceDigest = computeFunctionSourceDigest(source);
  const totalCount = testCases.length;

  const violations = checkFunctionSourceSafety(source);
  if (violations.length > 0) {
    return {
      ok: false,
      compiled: false,
      securityRejected: true,
      passedCount: 0,
      failedCount: totalCount,
      totalCount,
      diagnostics: violations.map(error => ({ stage: 'security', error })),
      sourceDigest,
    };
  }

  const diagnostics: FunctionSandboxDiagnostic[] = [];
  let passedCount = 0;
  let failedCount = 0;
  let compiled = false;

  for (const tc of testCases) {
    const mockMap = tc.mockCompute;
    const computeInvoke: SandboxedComputeInvoker | undefined = mockMap
      ? async (arg0: unknown) => {
          const key =
            typeof arg0 === 'string'
              ? arg0
              : arg0 && typeof arg0 === 'object' && 'name' in arg0 && typeof (arg0 as { name?: unknown }).name === 'string'
                ? (arg0 as { name: string }).name
                : arg0 && typeof arg0 === 'object' && 'endpointId' in arg0 && typeof (arg0 as { endpointId?: unknown }).endpointId === 'string'
                  ? (arg0 as { endpointId: string }).endpointId
                  : '';
          if (!key || !Object.hasOwn(mockMap, key)) {
            throw new Error(`No mockCompute response configured for endpoint "${key}"`);
          }
          const rawMock = mockMap[key];
          if (
            rawMock !== null &&
            typeof rawMock === 'object' &&
            !Array.isArray(rawMock) &&
            'status' in rawMock &&
            'result' in rawMock
          ) {
            return rawMock;
          }
          return {
            id: 'mock-compute-invocation',
            status: 'succeeded',
            endpointName: key,
            result: rawMock,
          };
        }
      : undefined;

    try {
      const actual = await executeSandboxedFunction({
        name,
        language,
        source,
        expectedSourceDigest: sourceDigest,
        input: tc.input,
        timeoutMs: options?.timeoutMs ?? SANDBOX_TIMEOUT_MS,
        computeInvoke,
      });
      compiled = true;
      const expectedCanonical = canonicalizeJson(tc.expectedOutput === undefined ? null : tc.expectedOutput);
      const actualCanonical = canonicalizeJson(actual);
      if (actualCanonical === expectedCanonical) {
        passedCount += 1;
      } else {
        failedCount += 1;
        diagnostics.push({
          stage: 'assertion',
          testName: tc.name,
          error: `用例「${tc.name}」输出不匹配：期望 ${expectedCanonical}，实际 ${actualCanonical}`,
          actual,
          expected: tc.expectedOutput,
        });
      }
    } catch (error) {
      failedCount += 1;
      const isCompile = error instanceof FunctionFailed && error.code === 'compile';
      if (!isCompile) compiled = true;
      diagnostics.push({
        stage: isCompile ? 'compile' : 'runtime',
        testName: tc.name,
        error: error instanceof Error ? error.message : String(error),
        expected: tc.expectedOutput,
      });
    }
  }

  return {
    ok: failedCount === 0,
    compiled,
    passedCount,
    failedCount,
    totalCount,
    diagnostics,
    sourceDigest,
  };
}
