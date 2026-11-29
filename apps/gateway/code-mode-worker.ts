import { parentPort } from 'node:worker_threads';
import {
  getQuickJS,
  type QuickJSContext,
  type QuickJSDeferredPromise,
  type QuickJSHandle,
  type QuickJSRuntime,
} from 'quickjs-emscripten';

type HostToWorkerMessage =
  | { kind: 'run'; runId: number; code: string; writable: boolean; deadlineMs: number }
  | { kind: 'response'; runId: number; id: number; value: string }
  | { kind: 'cancel'; runId: number };

const port = parentPort!;
const QuickJS = await getQuickJS();

interface ActiveRun {
  runId: number;
  runtime: QuickJSRuntime;
  vm: QuickJSContext;
  pending: Map<number, QuickJSDeferredPromise>;
  handles: QuickJSHandle[];
  jsonObj: QuickJSHandle;
  jsonStringify: QuickJSHandle;
  jsonParse: QuickJSHandle;
  result?: QuickJSHandle;
  closed: boolean;
  cleanup(): void;
  step(): void;
  fail(error: unknown): void;
}

let active: ActiveRun | undefined;

function extractErrorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  if (error && typeof error === 'object' && 'message' in error) {
    return String((error as { message: unknown }).message);
  }
  return typeof error === 'string' && error ? error : 'The program failed';
}

function dumpRejectedError(vm: QuickJSContext, handle: QuickJSHandle): Error {
  let dumped: unknown;
  try {
    dumped = vm.dump(handle);
  } finally {
    handle.dispose();
  }
  return new Error(extractErrorMessage(dumped));
}

function startRun(runId: number, code: string, writable: boolean, deadlineMs: number) {
  active?.cleanup();
  const runtime = QuickJS.newRuntime();
  const deadline = Date.now() + Math.max(50, deadlineMs - 500);
  runtime.setInterruptHandler(() => Date.now() >= deadline);
  runtime.setMemoryLimit(16 * 1024 * 1024);
  runtime.setMaxStackSize(512 * 1024);
  const vm = runtime.newContext();
  const pending = new Map<number, QuickJSDeferredPromise>();
  const handles: QuickJSHandle[] = [];
  const track = (handle: QuickJSHandle) => {
    handles.push(handle);
    return handle;
  };
  let sequence = 0;

  const jsonObj = track(vm.getProp(vm.global, 'JSON'));
  const jsonStringify = track(vm.getProp(jsonObj, 'stringify'));
  const jsonParse = track(vm.getProp(jsonObj, 'parse'));
  const objectCtor = track(vm.getProp(vm.global, 'Object'));
  const objectFreeze = track(vm.getProp(objectCtor, 'freeze'));
  const promiseCtor = track(vm.getProp(vm.global, 'Promise'));
  const promiseResolve = track(vm.getProp(promiseCtor, 'resolve'));

  const run: ActiveRun = {
    runId,
    runtime,
    vm,
    pending,
    handles,
    jsonObj,
    jsonStringify,
    jsonParse,
    closed: false,
    cleanup() {
      if (this.closed) return;
      this.closed = true;
      if (active === this) active = undefined;
      for (const deferred of this.pending.values()) deferred.dispose();
      this.pending.clear();
      if (this.result?.alive) this.result.dispose();
      for (let i = this.handles.length - 1; i >= 0; i--) {
        const handle = this.handles[i]!;
        if (handle.alive) handle.dispose();
      }
      this.handles.length = 0;
      this.vm.dispose();
      this.runtime.dispose();
    },
    fail(error: unknown) {
      const wasClosed = this.closed;
      this.cleanup();
      if (!wasClosed) {
        port.postMessage({
          kind: 'invalid',
          runId,
          message: extractErrorMessage(error).slice(0, 240),
        });
      }
    },
    step() {
      if (this.closed || !this.result) return;
      try {
        for (;;) {
          const jobs = this.runtime.executePendingJobs();
          if (jobs.error) {
            throw dumpRejectedError(this.vm, jobs.error);
          }
          const state = this.vm.getPromiseState(this.result);
          if (state.type === 'pending') {
            if (this.pending.size === 0) {
              throw new Error('Promise never settled because QuickJS has no pending Ontology requests');
            }
            return;
          }
          if (state.type === 'rejected') {
            throw dumpRejectedError(this.vm, state.error);
          }
          let serializedValue: string;
          try {
            const jsonResult = this.vm.callFunction(this.jsonStringify, this.jsonObj, state.value);
            if (jsonResult.error) throw dumpRejectedError(this.vm, jsonResult.error);
            try {
              if (this.vm.typeof(jsonResult.value) !== 'string') {
                throw new Error('Return a JSON value');
              }
              serializedValue = this.vm.getString(jsonResult.value);
            } finally {
              jsonResult.value.dispose();
            }
          } finally {
            if (!state.notAPromise && state.value.alive) state.value.dispose();
          }
          this.cleanup();
          port.postMessage({ kind: 'result', runId, value: serializedValue });
          return;
        }
      } catch (error) {
        this.fail(error);
      }
    },
  };

  active = run;

  const makeOperation = (operation: 'query' | 'action') =>
    vm.newFunction(operation === 'action' ? 'applyAction' : 'query', (inputHandle) => {
      const jsonCall = vm.callFunction(jsonStringify, jsonObj, inputHandle ?? vm.undefined);
      if (jsonCall.error) {
        throw dumpRejectedError(vm, jsonCall.error);
      }
      let inputText: string;
      try {
        if (vm.typeof(jsonCall.value) !== 'string') {
          throw new Error((operation === 'action' ? 'Code Mode Action' : 'Code Mode query') + ' requires an object');
        }
        inputText = vm.getString(jsonCall.value);
      } finally {
        jsonCall.value.dispose();
      }
      const id = ++sequence;
      const deferred = vm.newPromise();
      pending.set(id, deferred);
      port.postMessage({ kind: 'request', runId, operation, id, input: inputText });
      return deferred.handle;
    });

  try {
    const api = track(vm.newObject());
    makeOperation('query').consume(fn => vm.setProp(api, 'query', fn));
    if (writable) {
      makeOperation('action').consume(fn => vm.setProp(api, 'applyAction', fn));
    }
    const frozen = vm.callFunction(objectFreeze, objectCtor, api);
    if (frozen.error) throw dumpRejectedError(vm, frozen.error);
    frozen.value.dispose();

    const evaluated = vm.evalCode(`(${code}\n)`, 'ontology-query.js');
    if (evaluated.error) throw dumpRejectedError(vm, evaluated.error);
    const program = track(evaluated.value);
    if (vm.typeof(program) !== 'function') {
      throw new Error('Code Mode expects a function such as async ({ query }) => { ... }');
    }

    const invoked = vm.callFunction(program, vm.undefined, api);
    if (invoked.error) throw dumpRejectedError(vm, invoked.error);
    const wrapped = vm.callFunction(promiseResolve, promiseCtor, invoked.value);
    invoked.value.dispose();
    if (wrapped.error) throw dumpRejectedError(vm, wrapped.error);
    run.result = wrapped.value;
    run.step();
  } catch (error) {
    run.fail(error);
  }
}

port.on('message', (message: HostToWorkerMessage) => {
  if (message.kind === 'run') {
    startRun(message.runId, message.code, message.writable, message.deadlineMs);
    return;
  }
  if (message.kind === 'cancel') {
    if (active?.runId === message.runId) {
      active.cleanup();
    }
    port.postMessage({ kind: 'cancelled', runId: message.runId });
    return;
  }
  if (message.kind === 'response' && active?.runId === message.runId && !active.closed) {
    const deferred = active.pending.get(message.id);
    if (!deferred) return;
    active.pending.delete(message.id);
    try {
      active.vm.newString(message.value).consume(strHandle => {
        const parsed = active!.vm.callFunction(active!.jsonParse, active!.jsonObj, strHandle);
        if (parsed.error) {
          deferred.reject(parsed.error);
          parsed.error.dispose();
        } else {
          deferred.resolve(parsed.value);
          parsed.value.dispose();
        }
      });
      active.step();
    } catch (error) {
      active.fail(error);
    }
  }
});
