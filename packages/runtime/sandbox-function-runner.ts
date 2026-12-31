import { AsyncResource } from 'node:async_hooks';
import { createHash } from 'node:crypto';
import { stripTypeScriptTypes } from 'node:module';
import { Worker } from 'node:worker_threads';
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
const DEFAULT_MAX_WARM_WORKERS = 4;
const DEFAULT_MAX_CONCURRENT_RUNS = 16;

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

const REGEX_PREFIX_KEYWORDS = new Set([
  'return',
  'throw',
  'case',
  'in',
  'instanceof',
  'of',
  'typeof',
  'void',
  'delete',
  'new',
  'await',
  'yield',
  'do',
  'else',
  'break',
  'continue',
  'debugger',
  'default',
  'export',
]);

const EXPR_BRACE_KEYWORDS = new Set([
  'return',
  'throw',
  'yield',
  'await',
  'typeof',
  'void',
  'delete',
  'in',
  'instanceof',
  'of',
  'new',
  'default',
]);

const CONTROL_PAREN_KEYWORDS = new Set(['if', 'while', 'for', 'with']);

function isIdentifierStart(ch: string): boolean {
  const code = ch.charCodeAt(0);
  return (
    (code >= 65 && code <= 90)
    || (code >= 97 && code <= 122)
    || code === 95
    || code === 36
    || code >= 0x80
  );
}

function isIdentifierPart(ch: string): boolean {
  const code = ch.charCodeAt(0);
  return isIdentifierStart(ch) || (code >= 48 && code <= 57);
}

function isHexDigit(ch: string): boolean {
  const code = ch.charCodeAt(0);
  return (code >= 48 && code <= 57) || (code >= 65 && code <= 70) || (code >= 97 && code <= 102);
}

function tryReadUnicodeEscape(source: string, index: number): { char: string; nextIndex: number } | null {
  if (source[index] !== '\\' || source[index + 1] !== 'u') return null;
  if (source[index + 2] === '{') {
    let end = index + 3;
    while (end < source.length && isHexDigit(source[end]!)) end += 1;
    if (end > index + 3 && source[end] === '}') {
      const cp = Number.parseInt(source.slice(index + 3, end), 16);
      if (Number.isFinite(cp) && cp >= 0 && cp <= 0x10ffff) {
        return { char: String.fromCodePoint(cp), nextIndex: end + 1 };
      }
    }
    return null;
  }
  const hex = source.slice(index + 2, index + 6);
  if (hex.length === 4 && /^[0-9a-fA-F]{4}$/.test(hex)) {
    const cp = Number.parseInt(hex, 16);
    return { char: String.fromCharCode(cp), nextIndex: index + 6 };
  }
  return null;
}

/**
 * String-, template-literal-, regex-, and comment-aware JS/TS lexical scanner.
 *
 * Strips ONLY real `//` and `/* ... *\/` comments (preserving newlines) while keeping
 * string literals, template literals (including arbitrarily nested `${ ... }` expressions),
 * and regular expression literals intact so constructs like
 * `const a = "/*"; process.exit(1); const b = "*\/";` can NEVER hide code inside fake comments.
 * Also decodes JS Unicode identifier escapes (`\uXXXX` / `\u{X...}`) outside literals so
 * obfuscated identifiers like `pr\u006fcess` are normalized before safety matching.
 */
export function stripCommentsPreserveLines(source: string): string {
  const out: string[] = [];
  const len = source.length;
  // Stacks track JS/TS syntactic context so regex literals after control-header `)`
  // (if/while/for/with) and statement-block `}` are never mis-tokenized as division + fake comments.
  const parenStack: Array<'control' | 'expr'> = [];
  const braceStack: Array<'block' | 'expr' | 'template'> = [];
  const ternaryStack: number[] = [0];
  let inTemplateText = false;
  let prevTokenAllowsRegex = true;
  type PrevTokenKind =
    | 'start'
    | 'ident'
    | 'keyword'
    | 'dot'
    | 'literal'
    | 'regex'
    | 'expr_op'
    | 'stmt_punct'
    | 'colon_expr'
    | 'colon_stmt'
    | 'arrow'
    | 'open_paren'
    | 'close_paren_control'
    | 'close_paren_expr'
    | 'open_bracket'
    | 'close_bracket'
    | 'open_brace_block'
    | 'open_brace_expr'
    | 'close_brace_block'
    | 'close_brace_expr'
    | 'template_expr_start';
  let prevKind: PrevTokenKind = 'start';
  let prevWord = '';
  let prevPrevWord = '';
  let i = 0;

  while (i < len) {
    if (inTemplateText) {
      const ch = source[i]!;
      if (ch === '\\') {
        out.push(ch);
        if (i + 1 < len) {
          out.push(source[i + 1]!);
          i += 2;
        } else {
          i += 1;
        }
        continue;
      }
      if (ch === '`') {
        out.push(ch);
        inTemplateText = false;
        prevTokenAllowsRegex = false;
        prevKind = 'literal';
        prevPrevWord = '';
        prevWord = '';
        i += 1;
        continue;
      }
      if (ch === '$' && source[i + 1] === '{') {
        out.push('${');
        braceStack.push('template');
        ternaryStack.push(0);
        inTemplateText = false;
        prevTokenAllowsRegex = true;
        prevKind = 'template_expr_start';
        prevPrevWord = '';
        prevWord = '';
        i += 2;
        continue;
      }
      out.push(ch);
      i += 1;
      continue;
    }

    const ch = source[i]!;
    const next = source[i + 1];

    // Whitespace preserves previous token context.
    if (ch === ' ' || ch === '\t' || ch === '\r' || ch === '\n' || ch === '\f' || ch === '\v') {
      out.push(ch);
      i += 1;
      continue;
    }

    // Line comment `// ...`
    if (ch === '/' && next === '/') {
      out.push(' ');
      i += 2;
      while (i < len && source[i] !== '\n' && source[i] !== '\r') {
        i += 1;
      }
      continue;
    }

    // Block comment `/* ... */`
    if (ch === '/' && next === '*') {
      out.push(' ');
      i += 2;
      while (i < len) {
        if (source[i] === '*' && source[i + 1] === '/') {
          i += 2;
          break;
        }
        if (source[i] === '\n') out.push('\n');
        i += 1;
      }
      continue;
    }

    // String literals `'...'` and `"..."`
    if (ch === '\'' || ch === '"') {
      const quote = ch;
      out.push(ch);
      i += 1;
      while (i < len) {
        const c = source[i]!;
        out.push(c);
        if (c === '\\') {
          if (i + 1 < len) {
            out.push(source[i + 1]!);
            i += 2;
          } else {
            i += 1;
          }
          continue;
        }
        i += 1;
        if (c === quote || c === '\n') break;
      }
      prevTokenAllowsRegex = false;
      prevKind = 'literal';
      prevPrevWord = '';
      prevWord = '';
      continue;
    }

    // Template literal opening `` ` ``
    if (ch === '`') {
      out.push(ch);
      inTemplateText = true;
      i += 1;
      continue;
    }

    // Regex literal `/.../[flags]` vs division operator `/`
    if (ch === '/' && prevTokenAllowsRegex) {
      out.push(ch);
      i += 1;
      let inCharClass = false;
      while (i < len) {
        const c = source[i]!;
        out.push(c);
        if (c === '\\') {
          if (i + 1 < len) {
            out.push(source[i + 1]!);
            i += 2;
          } else {
            i += 1;
          }
          continue;
        }
        if (c === '[') inCharClass = true;
        else if (c === ']') inCharClass = false;
        i += 1;
        if (c === '\n') break;
        if (c === '/' && !inCharClass) {
          while (i < len && /[a-zA-Z]/.test(source[i]!)) {
            out.push(source[i]!);
            i += 1;
          }
          break;
        }
      }
      prevTokenAllowsRegex = false;
      prevKind = 'regex';
      prevPrevWord = '';
      prevWord = '';
      continue;
    }

    // Braces `{` and `}` (statement block vs expression object literal vs template interpolation)
    if (ch === '{') {
      const isExprBrace: boolean =
        prevKind === 'expr_op'
        || prevKind === 'open_paren'
        || prevKind === 'open_bracket'
        || prevKind === 'template_expr_start'
        || prevKind === 'colon_expr'
        || (prevKind === 'keyword' && EXPR_BRACE_KEYWORDS.has(prevWord));
      const braceKind: 'block' | 'expr' = isExprBrace ? 'expr' : 'block';
      braceStack.push(braceKind);
      ternaryStack.push(0);
      out.push(ch);
      prevTokenAllowsRegex = true;
      prevKind = isExprBrace ? 'open_brace_expr' : 'open_brace_block';
      prevPrevWord = '';
      prevWord = '';
      i += 1;
      continue;
    }
    if (ch === '}') {
      const closedKind = braceStack.pop() ?? 'block';
      if (ternaryStack.length > 1) ternaryStack.pop();
      out.push(ch);
      if (closedKind === 'template') {
        inTemplateText = true;
        i += 1;
        continue;
      }
      if (closedKind === 'block') {
        prevTokenAllowsRegex = true;
        prevKind = 'close_brace_block';
      } else {
        prevTokenAllowsRegex = false;
        prevKind = 'close_brace_expr';
      }
      prevPrevWord = '';
      prevWord = '';
      i += 1;
      continue;
    }

    // Identifiers and keywords (with JS Unicode escape normalization)
    if (isIdentifierStart(ch) || (ch === '\\' && next === 'u')) {
      let ident = '';
      while (i < len) {
        const c = source[i]!;
        if (c === '\\' && source[i + 1] === 'u') {
          const decoded = tryReadUnicodeEscape(source, i);
          if (decoded && (ident.length === 0 ? isIdentifierStart(decoded.char) : isIdentifierPart(decoded.char))) {
            ident += decoded.char;
            i = decoded.nextIndex;
            continue;
          }
          break;
        }
        if (ident.length === 0 ? isIdentifierStart(c) : isIdentifierPart(c)) {
          ident += c;
          i += 1;
          continue;
        }
        break;
      }
      if (ident.length > 0) {
        out.push(ident);
        const isPropertyAccess: boolean = prevKind === 'dot';
        const isKeyword: boolean =
          !isPropertyAccess
          && (REGEX_PREFIX_KEYWORDS.has(ident) || CONTROL_PAREN_KEYWORDS.has(ident) || EXPR_BRACE_KEYWORDS.has(ident));
        prevTokenAllowsRegex = !isPropertyAccess && REGEX_PREFIX_KEYWORDS.has(ident);
        prevPrevWord = prevKind === 'keyword' || prevKind === 'ident' ? prevWord : '';
        prevWord = ident;
        prevKind = isKeyword ? 'keyword' : 'ident';
        continue;
      }
    }

    // Numeric literals
    if (ch >= '0' && ch <= '9') {
      while (i < len && /[0-9a-zA-Z_.]/.test(source[i]!)) {
        out.push(source[i]!);
        i += 1;
      }
      prevTokenAllowsRegex = false;
      prevKind = 'literal';
      prevPrevWord = '';
      prevWord = '';
      continue;
    }

    // Multi-char operators & punctuators
    if ((ch === '+' && next === '+') || (ch === '-' && next === '-')) {
      out.push(ch, next);
      // Preserve prevTokenAllowsRegex (prefix vs postfix) and clear word context.
      prevPrevWord = '';
      prevWord = '';
      i += 2;
      continue;
    }
    if (ch === '=' && next === '>') {
      out.push('=>');
      prevTokenAllowsRegex = true;
      prevKind = 'arrow';
      prevPrevWord = '';
      prevWord = '';
      i += 2;
      continue;
    }
    if (ch === '.' && next === '.' && source[i + 2] === '.') {
      out.push('...');
      prevTokenAllowsRegex = true;
      prevKind = 'expr_op';
      prevPrevWord = '';
      prevWord = '';
      i += 3;
      continue;
    }
    if (ch === '?' && next === '?') {
      out.push('??');
      prevTokenAllowsRegex = true;
      prevKind = 'expr_op';
      prevPrevWord = '';
      prevWord = '';
      i += 2;
      continue;
    }
    if (ch === '?' && next === '.' && !(source[i + 2] !== undefined && source[i + 2]! >= '0' && source[i + 2]! <= '9')) {
      out.push('?.');
      prevTokenAllowsRegex = false;
      prevKind = 'dot';
      prevPrevWord = '';
      prevWord = '';
      i += 2;
      continue;
    }

    out.push(ch);
    if (ch === '(') {
      const isControlParen: boolean =
        prevKind === 'keyword'
        && (CONTROL_PAREN_KEYWORDS.has(prevWord) || (prevWord === 'await' && prevPrevWord === 'for'));
      parenStack.push(isControlParen ? 'control' : 'expr');
      ternaryStack.push(0);
      prevTokenAllowsRegex = true;
      prevKind = 'open_paren';
    } else if (ch === ')') {
      const closedParen = parenStack.pop() ?? 'expr';
      if (ternaryStack.length > 1) ternaryStack.pop();
      if (closedParen === 'control') {
        prevTokenAllowsRegex = true;
        prevKind = 'close_paren_control';
      } else {
        prevTokenAllowsRegex = false;
        prevKind = 'close_paren_expr';
      }
    } else if (ch === '[') {
      ternaryStack.push(0);
      prevTokenAllowsRegex = true;
      prevKind = 'open_bracket';
    } else if (ch === ']') {
      if (ternaryStack.length > 1) ternaryStack.pop();
      prevTokenAllowsRegex = false;
      prevKind = 'close_bracket';
    } else if (ch === '.') {
      prevTokenAllowsRegex = false;
      prevKind = 'dot';
    } else if (ch === ';') {
      prevTokenAllowsRegex = true;
      prevKind = 'stmt_punct';
    } else if (ch === '?') {
      ternaryStack[ternaryStack.length - 1] = (ternaryStack[ternaryStack.length - 1] ?? 0) + 1;
      prevTokenAllowsRegex = true;
      prevKind = 'expr_op';
    } else if (ch === ':') {
      const topTernary = ternaryStack[ternaryStack.length - 1] ?? 0;
      const inExprBrace = braceStack.length > 0 && braceStack[braceStack.length - 1] === 'expr';
      if (topTernary > 0) {
        ternaryStack[ternaryStack.length - 1] = topTernary - 1;
        prevKind = 'colon_expr';
      } else if (inExprBrace) {
        prevKind = 'colon_expr';
      } else {
        prevKind = 'colon_stmt';
      }
      prevTokenAllowsRegex = true;
    } else if (',=!&|^~+-*%<>/'.includes(ch)) {
      prevTokenAllowsRegex = true;
      prevKind = 'expr_op';
    }
    prevPrevWord = '';
    prevWord = '';
    i += 1;
  }

  return out.join('');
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

// Self-contained worker_threads QuickJS WASM sandbox script (zero relative imports so it works
// identically under tsx, tsc dist/, dist/engine/, and SEA bundles).
const SANDBOX_WORKER_SCRIPT = `'use strict';
const { parentPort, workerData } = require('node:worker_threads');

const port = parentPort;
const MAX_MEMORY_BYTES = ${MAX_SANDBOX_MEMORY_BYTES};
const RESET_MEMORY_THRESHOLD_BYTES = ${Math.floor(MAX_SANDBOX_MEMORY_BYTES / 2)};
const MAX_STACK_BYTES = ${MAX_SANDBOX_STACK_BYTES};
const MAX_RUNS_PER_RUNTIME = 256;

let QuickJS = null;
let warmRuntime = undefined;
let runsOnWarmRuntime = 0;
let active = undefined;

const quickJsReady = import(workerData.quickjsUrl).then(async (mod) => {
  QuickJS = await mod.getQuickJS();
  return QuickJS;
});

function acquireRuntime() {
  if (warmRuntime && warmRuntime.alive) return warmRuntime;
  const rt = QuickJS.newRuntime();
  rt.setMemoryLimit(MAX_MEMORY_BYTES);
  rt.setMaxStackSize(MAX_STACK_BYTES);
  warmRuntime = rt;
  runsOnWarmRuntime = 0;
  return rt;
}

function releaseOrResetRuntime(rt, healthy) {
  if (!rt || !rt.alive) {
    if (warmRuntime === rt) warmRuntime = undefined;
    runsOnWarmRuntime = 0;
    return;
  }
  try { rt.removeInterruptHandler(); } catch {}
  let mustReset = !healthy || rt.hasPendingJob() || ++runsOnWarmRuntime >= MAX_RUNS_PER_RUNTIME;
  if (!mustReset && (runsOnWarmRuntime & 15) === 0) {
    let probeCtx;
    try {
      probeCtx = rt.newContext();
      const usage = rt.computeMemoryUsage().consume((h) => probeCtx.dump(h));
      if ((usage && usage.memory_used_size > RESET_MEMORY_THRESHOLD_BYTES) || (usage && usage.atom_count > 16384)) {
        mustReset = true;
      }
    } catch {
      mustReset = true;
    } finally {
      if (probeCtx) try { probeCtx.dispose(); } catch {}
    }
  }
  if (mustReset) {
    if (warmRuntime === rt) warmRuntime = undefined;
    runsOnWarmRuntime = 0;
    try {
      let guard = 0;
      while (rt.hasPendingJob() && guard++ < 256) {
        const job = rt.executePendingJobs(1);
        if (job.error) job.error.dispose();
      }
    } catch {}
    try { rt.dispose(); } catch {}
  }
}

function extractErrorMessage(err) {
  if (err instanceof Error) return err.message;
  if (err && typeof err === 'object' && 'message' in err) return String(err.message);
  return typeof err === 'string' && err ? err : 'Sandboxed function failed';
}

function extractQuickJsError(vmCtx, handle) {
  let dumped;
  try {
    dumped = vmCtx.dump(handle);
  } finally {
    if (handle && handle.alive) handle.dispose();
  }
  return extractErrorMessage(dumped);
}

process.on('uncaughtException', (err) => {
  const current = active;
  if (current && !current.closed) {
    current.fail('runtime', extractErrorMessage(err));
  }
});

process.on('unhandledRejection', (reason) => {
  const current = active;
  if (current && !current.closed) {
    current.fail('runtime', extractErrorMessage(reason));
  }
});

async function startRun(msg) {
  try {
    await quickJsReady;
  } catch (err) {
    port.postMessage({ kind: 'error', runId: msg.runId, stage: 'runtime', message: 'Failed to initialize QuickJS sandbox: ' + extractErrorMessage(err) });
    return;
  }

  if (active) active.cleanup(false);
  port.postMessage({ kind: 'started', runId: msg.runId });

  const runtime = acquireRuntime();
  let cpuBudgetUsedMs = 0;
  let stepStartedAt = Date.now();
  let timedOut = false;

  runtime.setInterruptHandler(() => {
    const elapsed = cpuBudgetUsedMs + (Date.now() - stepStartedAt);
    if (elapsed >= msg.cpuTimeoutMs) {
      timedOut = true;
      return true;
    }
    return false;
  });

  const vmCtx = runtime.newContext();
  const handles = [];
  const track = (h) => { handles.push(h); return h; };
  const pendingCompute = new Map();
  let computeCallCount = 0;
  let computeSeq = 0;

  const jsonObj = track(vmCtx.getProp(vmCtx.global, 'JSON'));
  const jsonStringify = track(vmCtx.getProp(jsonObj, 'stringify'));
  const jsonParse = track(vmCtx.getProp(jsonObj, 'parse'));
  const objectCtor = track(vmCtx.getProp(vmCtx.global, 'Object'));
  const objectFreeze = track(vmCtx.getProp(objectCtor, 'freeze'));
  const promiseCtor = track(vmCtx.getProp(vmCtx.global, 'Promise'));
  const promiseResolve = track(vmCtx.getProp(promiseCtor, 'resolve'));

  const serializeHandle = (handle) => {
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

  const run = {
    runId: msg.runId,
    name: msg.name,
    cpuTimeoutMs: msg.cpuTimeoutMs,
    maxOutputBytes: msg.maxOutputBytes,
    runtime,
    vmCtx,
    pendingCompute,
    handles,
    jsonObj,
    jsonStringify,
    jsonParse,
    resultPromise: null,
    closed: false,
    cleanup(healthy) {
      if (this.closed) return;
      this.closed = true;
      if (active === this) active = undefined;
      for (const deferred of this.pendingCompute.values()) {
        try { deferred.dispose(); } catch {}
      }
      this.pendingCompute.clear();
      for (let i = this.handles.length - 1; i >= 0; i--) {
        const h = this.handles[i];
        if (h && h.alive) {
          try { h.dispose(); } catch {}
        }
      }
      this.handles.length = 0;
      try { this.vmCtx.dispose(); } catch {}
      releaseOrResetRuntime(this.runtime, Boolean(healthy));
    },
    fail(stage, message) {
      const wasClosed = this.closed;
      this.cleanup(false);
      if (!wasClosed) {
        port.postMessage({ kind: 'error', runId: this.runId, stage, message: String(message || 'Sandboxed function failed').slice(0, 1000) });
      }
    },
    step() {
      if (this.closed || !this.resultPromise) return;
      try {
        for (;;) {
          stepStartedAt = Date.now();
          const jobs = this.runtime.executePendingJobs();
          cpuBudgetUsedMs += Date.now() - stepStartedAt;
          if (jobs.error) {
            const errMsg = extractQuickJsError(this.vmCtx, jobs.error);
            if (timedOut) {
              this.fail('timeout', 'Function "' + this.name + '" timed out after ' + this.cpuTimeoutMs + 'ms');
            } else {
              this.fail('runtime', 'Function "' + this.name + '" failed: ' + errMsg);
            }
            return;
          }

          const state = this.vmCtx.getPromiseState(this.resultPromise);
          if (state.type === 'rejected') {
            const errMsg = extractQuickJsError(this.vmCtx, state.error);
            if (timedOut) {
              this.fail('timeout', 'Function "' + this.name + '" timed out after ' + this.cpuTimeoutMs + 'ms');
            } else {
              this.fail('runtime', 'Function "' + this.name + '" failed: ' + errMsg);
            }
            return;
          }
          if (state.type === 'fulfilled') {
            let outputJson;
            try {
              const strOutcome = this.vmCtx.callFunction(this.jsonStringify, this.jsonObj, state.value);
              if (strOutcome.error) {
                this.fail('contract', 'Function "' + this.name + '" returned a non-serializable value: ' + extractQuickJsError(this.vmCtx, strOutcome.error));
                return;
              }
              try {
                if (this.vmCtx.typeof(strOutcome.value) !== 'string') {
                  this.fail('contract', 'Function "' + this.name + '" returned undefined or non-JSON value');
                  return;
                }
                outputJson = this.vmCtx.getString(strOutcome.value);
              } finally {
                strOutcome.value.dispose();
              }
            } finally {
              if (!state.notAPromise && state.value && state.value.alive) state.value.dispose();
            }
            if (Buffer.byteLength(outputJson, 'utf8') > this.maxOutputBytes) {
              this.fail('output', 'Function "' + this.name + '" output exceeded maximum ' + this.maxOutputBytes + ' bytes');
              return;
            }
            this.cleanup(true);
            port.postMessage({ kind: 'result', runId: this.runId, valueJson: outputJson });
            return;
          }

          // Promise is still pending
          if (this.pendingCompute.size === 0) {
            this.fail('runtime', 'Function "' + this.name + '" returned an unsettled Promise with no pending governed compute operations');
            return;
          }
          return;
        }
      } catch (err) {
        this.fail(timedOut ? 'timeout' : 'runtime', extractErrorMessage(err));
      }
    },
  };

  active = run;

  try {
    const guestContext = track(vmCtx.newObject());
    if (msg.hasCompute) {
      const computeObj = track(vmCtx.newObject());
      const invokeFn = track(vmCtx.newFunction('invoke', (arg0, arg1, arg2) => {
        if (++computeCallCount > msg.maxComputeCalls) {
          throw new Error('Function "' + msg.name + '" exceeded maximum compute.invoke calls (' + msg.maxComputeCalls + ')');
        }
        const arg0Json = arg0 && vmCtx.typeof(arg0) !== 'undefined' ? serializeHandle(arg0) : undefined;
        const arg1Json = arg1 && vmCtx.typeof(arg1) !== 'undefined' ? serializeHandle(arg1) : undefined;
        const arg2Json = arg2 && vmCtx.typeof(arg2) !== 'undefined' ? serializeHandle(arg2) : undefined;

        const callId = ++computeSeq;
        const deferred = vmCtx.newPromise();
        pendingCompute.set(callId, deferred);
        port.postMessage({
          kind: 'compute_request',
          runId: msg.runId,
          callId,
          arg0Json,
          arg1Json,
          arg2Json,
        });
        return deferred.handle;
      }));
      vmCtx.setProp(computeObj, 'invoke', invokeFn);
      const frozenCompute = vmCtx.callFunction(objectFreeze, objectCtor, computeObj);
      if (frozenCompute.error) {
        run.fail('runtime', extractQuickJsError(vmCtx, frozenCompute.error));
        return;
      }
      frozenCompute.value.dispose();
      vmCtx.setProp(guestContext, 'compute', computeObj);
    }
    const frozenContext = vmCtx.callFunction(objectFreeze, objectCtor, guestContext);
    if (frozenContext.error) {
      run.fail('runtime', extractQuickJsError(vmCtx, frozenContext.error));
      return;
    }
    frozenContext.value.dispose();

    // Freeze core prototypes inside QuickJS realm
    stepStartedAt = Date.now();
    const freezeProtos = vmCtx.evalCode(
      "'use strict'; Object.freeze(Object.prototype); Object.freeze(Array.prototype); Object.freeze(Function.prototype); Object.freeze(String.prototype); Object.freeze(Number.prototype);",
      'sandbox-init.js',
    );
    cpuBudgetUsedMs += Date.now() - stepStartedAt;
    if (freezeProtos.error) freezeProtos.error.dispose();
    else freezeProtos.value.dispose();

    // Compile entry function
    stepStartedAt = Date.now();
    const evaluated = vmCtx.evalCode(msg.entryWrapper, msg.name + '.sandbox.js');
    cpuBudgetUsedMs += Date.now() - stepStartedAt;
    if (evaluated.error) {
      const errMsg = extractQuickJsError(vmCtx, evaluated.error);
      if (timedOut) {
        run.fail('timeout', 'Function "' + msg.name + '" timed out after ' + msg.cpuTimeoutMs + 'ms');
      } else {
        run.fail('compile', 'Function "' + msg.name + '" compile error: ' + errMsg);
      }
      return;
    }
    const entryFn = track(evaluated.value);
    if (vmCtx.typeof(entryFn) !== 'function') {
      run.fail('compile', 'Function "' + msg.name + '" has no callable entry point (expected function ' + msg.name + ', transform, run, handler, or main)');
      return;
    }

    // Parse input inside QuickJS realm
    let inputHandle;
    const strH = vmCtx.newString(msg.serializedInput);
    try {
      const parsed = vmCtx.callFunction(jsonParse, jsonObj, strH);
      if (parsed.error) {
        run.fail('runtime', 'Failed to parse function input inside sandbox: ' + extractQuickJsError(vmCtx, parsed.error));
        return;
      }
      inputHandle = track(parsed.value);
    } finally {
      strH.dispose();
    }

    // Invoke entry function
    stepStartedAt = Date.now();
    const callOutcome = vmCtx.callFunction(entryFn, vmCtx.undefined, inputHandle, guestContext);
    cpuBudgetUsedMs += Date.now() - stepStartedAt;
    if (callOutcome.error) {
      const errMsg = extractQuickJsError(vmCtx, callOutcome.error);
      if (timedOut) {
        run.fail('timeout', 'Function "' + msg.name + '" timed out after ' + msg.cpuTimeoutMs + 'ms');
      } else {
        run.fail('runtime', 'Function "' + msg.name + '" failed: ' + errMsg);
      }
      return;
    }
    const wrapped = vmCtx.callFunction(promiseResolve, promiseCtor, callOutcome.value);
    callOutcome.value.dispose();
    if (wrapped.error) {
      run.fail('runtime', extractQuickJsError(vmCtx, wrapped.error));
      return;
    }
    run.resultPromise = track(wrapped.value);
    run.step();
  } catch (err) {
    run.fail(timedOut ? 'timeout' : 'runtime', extractErrorMessage(err));
  }
}

port.on('message', (msg) => {
  if (!msg || typeof msg !== 'object') return;
  if (msg.kind === 'run') {
    void startRun(msg);
    return;
  }
  if (msg.kind === 'cancel') {
    if (active && active.runId === msg.runId) {
      active.cleanup(false);
    }
    port.postMessage({ kind: 'cancelled', runId: msg.runId });
    return;
  }
  if (msg.kind === 'compute_response' && active && active.runId === msg.runId && !active.closed) {
    const deferred = active.pendingCompute.get(msg.callId);
    if (!deferred) return;
    active.pendingCompute.delete(msg.callId);
    try {
      if (msg.ok) {
        const strH = active.vmCtx.newString(msg.valueJson);
        try {
          const parsed = active.vmCtx.callFunction(active.jsonParse, active.jsonObj, strH);
          if (parsed.error) {
            deferred.reject(parsed.error);
            parsed.error.dispose();
          } else {
            deferred.resolve(parsed.value);
            parsed.value.dispose();
          }
        } finally {
          strH.dispose();
        }
      } else {
        const errObj = active.vmCtx.newError(String(msg.errorMessage || 'Compute invocation failed').slice(0, 500));
        if (msg.errorName) {
          const nameH = active.vmCtx.newString(String(msg.errorName));
          try { active.vmCtx.setProp(errObj, 'name', nameH); } finally { nameH.dispose(); }
        }
        deferred.reject(errObj);
        errObj.dispose();
      }
      active.step();
    } catch (err) {
      active.fail('runtime', extractErrorMessage(err));
    }
  }
});
`;

type SandboxWorkerOutgoing =
  | { kind: 'started'; runId: number }
  | { kind: 'result'; runId: number; valueJson: string }
  | { kind: 'error'; runId: number; stage: 'compile' | 'runtime' | 'contract' | 'timeout' | 'output' | 'memory'; message: string }
  | { kind: 'compute_request'; runId: number; callId: number; arg0Json?: string; arg1Json?: string; arg2Json?: string }
  | { kind: 'cancelled'; runId: number };

function resolveQuickJsModuleUrl(): string {
  try {
    if (typeof import.meta.resolve === 'function') {
      return import.meta.resolve('quickjs-emscripten');
    }
  } catch {
    // Fallback to bare specifier
  }
  return 'quickjs-emscripten';
}

class SandboxFunctionWorkerPool {
  private readonly idleWorkers: Worker[] = [];
  private running = 0;
  private nextRunId = 0;
  private closed = false;
  private readonly quickjsUrl = resolveQuickJsModuleUrl();

  private acquireWorker(): Worker {
    while (this.idleWorkers.length > 0) {
      const worker = this.idleWorkers.pop()!;
      worker.removeAllListeners('error');
      worker.removeAllListeners('exit');
      worker.ref();
      return worker;
    }
    return new Worker(SANDBOX_WORKER_SCRIPT, {
      eval: true,
      env: {},
      workerData: { quickjsUrl: this.quickjsUrl },
      resourceLimits: { maxOldGenerationSizeMb: 64, stackSizeMb: 2 },
    });
  }

  private releaseHealthyWorker(worker: Worker): void {
    if (this.closed || this.idleWorkers.length >= DEFAULT_MAX_WARM_WORKERS) {
      void worker.terminate();
      return;
    }
    const evict = () => {
      const idx = this.idleWorkers.indexOf(worker);
      if (idx >= 0) this.idleWorkers.splice(idx, 1);
    };
    worker.once('error', evict);
    worker.once('exit', evict);
    worker.unref();
    this.idleWorkers.push(worker);
  }

  async close(): Promise<void> {
    this.closed = true;
    const workers = this.idleWorkers.splice(0);
    await Promise.allSettled(workers.map(w => w.terminate()));
  }

  async run(params: {
    name: string;
    entryWrapper: string;
    serializedInput: string;
    cpuTimeoutMs: number;
    maxComputeCalls: number;
    signal?: AbortSignal;
    computeInvoke?: SandboxedComputeInvoker;
  }): Promise<unknown> {
    const { name, entryWrapper, serializedInput, cpuTimeoutMs, maxComputeCalls, signal, computeInvoke } = params;
    signal?.throwIfAborted();
    if (this.running >= DEFAULT_MAX_CONCURRENT_RUNS) {
      throw new ResourceExhausted(`Sandbox concurrency limit (${DEFAULT_MAX_CONCURRENT_RUNS}) exceeded`, 'deadline');
    }
    this.running += 1;

    const runId = ++this.nextRunId;
    const worker = this.acquireWorker();
    let open = true;
    let workerSettledCleanly = false;
    let inFlightCompute = 0;
    let lastComputeGovernanceError: Error | undefined;
    const inFlightTasks = new Set<Promise<void>>();

    // Hard wall-clock deadline guarantees worker termination even if QuickJS or WASM stalls.
    const cpuHardTimeoutMs = Math.max(cpuTimeoutMs + 350, Math.min(cpuTimeoutMs * 2 + 250, RUNTIME_SANDBOX_MAX_TIMEOUT_MS + 1000));
    const coldStartTimeoutMs = Math.max(5_000, cpuHardTimeoutMs);
    const maxWallCeilingMs = computeInvoke ? Math.max(30_000, cpuHardTimeoutMs * 4) : coldStartTimeoutMs + cpuHardTimeoutMs;

    const recycleOrTerminate = async (): Promise<void> => {
      if (workerSettledCleanly) {
        this.releaseHealthyWorker(worker);
        return;
      }
      const cancelled = await new Promise<boolean>((resolve) => {
        let settled = false;
        const done = (ok: boolean) => {
          if (settled) return;
          settled = true;
          clearTimeout(cancelTimer);
          worker.off('message', onCancelMsg);
          worker.off('error', onBad);
          worker.off('exit', onBad);
          resolve(ok);
        };
        const onCancelMsg = (msg: SandboxWorkerOutgoing) => {
          if (msg.runId === runId && (msg.kind === 'cancelled' || msg.kind === 'result' || msg.kind === 'error')) {
            done(true);
          }
        };
        const onBad = () => done(false);
        const cancelTimer = setTimeout(() => done(false), 100);
        cancelTimer.unref();
        worker.on('message', onCancelMsg);
        worker.once('error', onBad);
        worker.once('exit', onBad);
        try {
          worker.postMessage({ kind: 'cancel', runId });
        } catch {
          done(false);
        }
      });
      if (cancelled) {
        this.releaseHealthyWorker(worker);
      } else {
        await worker.terminate().catch(() => {});
      }
    };

    try {
      return await new Promise<unknown>((resolve, reject) => {
        let cpuWatchdog: ReturnType<typeof setTimeout> | undefined;
        let wallWatchdog: ReturnType<typeof setTimeout> | undefined;

        const clearWatchdogs = () => {
          if (cpuWatchdog) { clearTimeout(cpuWatchdog); cpuWatchdog = undefined; }
          if (wallWatchdog) { clearTimeout(wallWatchdog); wallWatchdog = undefined; }
        };

        const end = (error?: unknown, value?: unknown) => {
          if (!open) return;
          open = false;
          clearWatchdogs();
          if (signal) signal.removeEventListener('abort', onAbort);
          worker.off('message', onMessage);
          worker.off('error', onWorkerError);
          worker.off('exit', onWorkerExit);
          if (error !== undefined) reject(error);
          else resolve(value);
        };

        const armCpuWatchdog = (ms = cpuHardTimeoutMs) => {
          if (!open || inFlightCompute > 0) return;
          if (cpuWatchdog) clearTimeout(cpuWatchdog);
          cpuWatchdog = setTimeout(() => {
            void worker.terminate().catch(() => {});
            end(new ResourceExhausted(`Function "${name}" timed out after ${cpuTimeoutMs}ms`, 'deadline'));
          }, ms);
          cpuWatchdog.unref();
        };

        wallWatchdog = setTimeout(() => {
          void worker.terminate().catch(() => {});
          end(new ResourceExhausted(`Function "${name}" timed out after ${cpuTimeoutMs}ms`, 'deadline'));
        }, maxWallCeilingMs);
        wallWatchdog.unref();

        const onAbort = () => {
          end(signal?.reason ?? new Error('Aborted'));
        };
        if (signal) signal.addEventListener('abort', onAbort, { once: true });

        const onWorkerError = (err: Error) => {
          const msg = err?.message ?? 'Sandbox worker crashed';
          if (/memory|allocation|heap/i.test(msg)) {
            end(new ResourceExhausted(`Function "${name}" exceeded memory limit: ${msg}`, 'memory'));
          } else {
            end(new FunctionFailed(`Function "${name}" sandbox worker failed: ${msg}`, 'runtime'));
          }
        };

        const onWorkerExit = (code: number) => {
          if (code !== 0) {
            end(new ResourceExhausted(`Function "${name}" sandbox worker terminated (exit code ${code})`, 'deadline'));
          } else {
            end(new FunctionFailed(`Function "${name}" sandbox worker exited unexpectedly`, 'runtime'));
          }
        };

        // The worker can outlive its first invocation. Keep compute calls in this run's scope.
        const onMessage = AsyncResource.bind((message: SandboxWorkerOutgoing) => {
          if (!open || message.runId !== runId || message.kind === 'cancelled') return;

          if (message.kind === 'started') {
            armCpuWatchdog(cpuHardTimeoutMs);
            return;
          }

          if (message.kind === 'result') {
            workerSettledCleanly = true;
            if (Buffer.byteLength(message.valueJson, 'utf8') > MAX_SANDBOX_OUTPUT_BYTES) {
              end(new ResourceExhausted(`Function "${name}" output exceeded maximum ${MAX_SANDBOX_OUTPUT_BYTES} bytes`, 'output'));
              return;
            }
            try {
              end(undefined, JSON.parse(message.valueJson) as unknown);
            } catch {
              end(new FunctionFailed(`Function "${name}" returned undefined or non-JSON value`, 'contract'));
            }
            return;
          }

          if (message.kind === 'error') {
            workerSettledCleanly = true;
            if (message.stage === 'timeout') {
              end(new ResourceExhausted(message.message, 'deadline'));
              return;
            }
            if (message.stage === 'output') {
              end(new ResourceExhausted(message.message, 'output'));
              return;
            }
            if (message.stage === 'memory') {
              end(new ResourceExhausted(message.message, 'memory'));
              return;
            }
            if (message.stage === 'compile') {
              end(new FunctionFailed(message.message, 'compile'));
              return;
            }
            if (message.stage === 'contract') {
              end(new FunctionFailed(message.message, 'contract'));
              return;
            }
            if (lastComputeGovernanceError && message.message.includes(lastComputeGovernanceError.message.slice(0, 120))) {
              end(lastComputeGovernanceError);
              return;
            }
            if (/out of memory/i.test(message.message)) {
              end(new ResourceExhausted(`Function "${name}" exceeded memory limit`, 'memory'));
              return;
            }
            end(new FunctionFailed(message.message, 'runtime'));
            return;
          }

          if (message.kind === 'compute_request') {
            if (!computeInvoke) {
              worker.postMessage({
                kind: 'compute_response',
                runId,
                callId: message.callId,
                ok: false,
                errorMessage: 'Governed compute bridge is unavailable',
              });
              return;
            }
            inFlightCompute += 1;
            if (cpuWatchdog) {
              clearTimeout(cpuWatchdog);
              cpuWatchdog = undefined;
            }
            const task = (async () => {
              try {
                const raw0 = message.arg0Json !== undefined ? JSON.parse(message.arg0Json) : undefined;
                const raw1 = message.arg1Json !== undefined ? JSON.parse(message.arg1Json) : undefined;
                const raw2 = message.arg2Json !== undefined ? JSON.parse(message.arg2Json) : undefined;
                const result = await computeInvoke(raw0, raw1, raw2);
                if (!open) return;
                const valueJson = JSON.stringify(result === undefined ? null : result);
                if (Buffer.byteLength(valueJson, 'utf8') > MAX_SANDBOX_OUTPUT_BYTES) {
                  worker.postMessage({
                    kind: 'compute_response',
                    runId,
                    callId: message.callId,
                    ok: false,
                    errorMessage: 'Compute invocation response exceeded sandbox byte budget',
                  });
                  return;
                }
                worker.postMessage({
                  kind: 'compute_response',
                  runId,
                  callId: message.callId,
                  ok: true,
                  valueJson,
                });
              } catch (err) {
                if (!open) return;
                if (
                  err instanceof PermissionDenied
                  || err instanceof Conflict
                  || err instanceof InvalidInput
                  || err instanceof NotFound
                ) {
                  lastComputeGovernanceError = err;
                }
                const errorMessage = err instanceof Error ? err.message : String(err);
                const errorName = err instanceof Error ? err.name : undefined;
                worker.postMessage({
                  kind: 'compute_response',
                  runId,
                  callId: message.callId,
                  ok: false,
                  errorMessage: errorMessage.slice(0, 500),
                  errorName,
                });
              } finally {
                inFlightCompute = Math.max(0, inFlightCompute - 1);
                armCpuWatchdog();
              }
            })();
            inFlightTasks.add(task);
            void task.finally(() => inFlightTasks.delete(task));
          }
        });

        worker.on('error', onWorkerError);
        worker.once('exit', onWorkerExit);
        worker.on('message', onMessage);
        armCpuWatchdog(coldStartTimeoutMs);

        worker.postMessage({
          kind: 'run',
          runId,
          name,
          entryWrapper,
          serializedInput,
          hasCompute: computeInvoke !== undefined,
          maxComputeCalls,
          cpuTimeoutMs,
          maxOutputBytes: MAX_SANDBOX_OUTPUT_BYTES,
        });
      });
    } finally {
      await Promise.allSettled([recycleOrTerminate(), ...inFlightTasks]);
      this.running = Math.max(0, this.running - 1);
    }
  }
}

const defaultWorkerPool = new SandboxFunctionWorkerPool();

/** Terminates any warm QuickJS sandbox worker threads (for clean shutdown or tests). */
export async function closeSandboxFunctionWorkers(): Promise<void> {
  await defaultWorkerPool.close();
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
 * Executes a digest-verified JS/TS Function component inside an isolated `worker_threads` +
 * QuickJS WebAssembly sandbox with strict lexical safety checks, hard memory/stack/CPU limits,
 * hard `worker.terminate()` timeout enforcement, and a JSON-only boundary (zero main-thread VM,
 * zero host prototype or Node API exposure). Optionally exposes a governed async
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

  // Fail-closed lexical safety check BEFORE entering sandbox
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

  return defaultWorkerPool.run({
    name,
    entryWrapper: buildEntryResolverScript(name, runnableSource),
    serializedInput,
    cpuTimeoutMs,
    maxComputeCalls,
    signal,
    computeInvoke,
  });
}

/**
 * Isolated `worker_threads` + QuickJS WASM unit-test verification harness for both sync and async
 * functions (including `context.compute.invoke` with per-test `mockCompute`) with zero host I/O,
 * zero main-thread blocking, and hard worker termination on timeout/OOM.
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

/**
 * Isolated pure-function compilation and unit-test harness backed by `worker_threads` + QuickJS WASM.
 * (Replaces legacy main-thread `node:vm` execution.)
 */
export async function runIsolatedFunctionSandbox(
  rawInput: z.output<typeof functionSandboxTestSchema>,
  options?: { timeoutMs?: number },
): Promise<FunctionSandboxResult> {
  return verifyFunctionInQuickJsSandbox(rawInput, options);
}
