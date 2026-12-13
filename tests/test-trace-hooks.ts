import { AsyncLocalStorage } from "node:async_hooks";
import { aroundAll, aroundEach, TestRunner, type RunnerTestSuite } from "vitest";

type TraceScope = { refused?: Error; readonly cleanup: boolean };
const scope = new AsyncLocalStorage<TraceScope>();

// A timer inherits its creator's async context, not the phase in which it
// fires. Grant teardown only while the registered callback is still running.
// Neither an old test result nor a suite between hooks implies cleanup.
function teardown<Args extends unknown[]>(hook: (...args: Args) => unknown) {
  return async (...args: Args) => {
    const invocation = { cleanup: true };
    try { return await scope.run(invocation, hook, ...args); }
    finally { invocation.cleanup = false; }
  };
}

function wrapTeardowns(suite: Readonly<RunnerTestSuite>) {
  const hooks = TestRunner.getSuiteHooks(suite);
  hooks.afterAll = hooks.afterAll.map(teardown);
  hooks.afterEach = hooks.afterEach.map(teardown);
  for (const task of suite.tasks) if (task.type === "suite") wrapTeardowns(task);
}

// Vitest 4 registers both context and imported onTestFinished callbacks by
// pushing onto this per-attempt list, and clears it before a retry. Keep its
// ordering and timeout wrappers, including when an afterEach hook fails.
type Finished = (context: unknown) => unknown;
class FinishHooks extends Array<Finished> {
  override push(...hooks: Finished[]) { return super.push(...hooks.map(teardown)); }
}

aroundEach((run, { task }) => {
  const attempt = task as typeof task & { onFinished?: Finished[] };
  const hooks = new FinishHooks();
  if (attempt.onFinished) hooks.push(...attempt.onFinished);
  attempt.onFinished = hooks;
  return scope.run({ cleanup: false }, run);
});

aroundAll(async (run, {}, file) => {
  const key = Symbol.for("pi-fabric.test-deletion-guard");
  const guard = (process as typeof process & { [key]?: { traceScope: () => TraceScope } })[key];
  if (!guard) throw new Error("Missing test deletion guard");
  wrapTeardowns(file);
  const workerScope = guard.traceScope;
  guard.traceScope = () => scope.getStore() ?? workerScope();
  try { await scope.run({ cleanup: false }, run); }
  finally { guard.traceScope = workerScope; }
});
