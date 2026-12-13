import { AsyncLocalStorage } from "node:async_hooks";
import { aroundAll, aroundEach, type RunnerTestSuite } from "vitest";

type TraceScope = { refused?: Error; readonly cleanup: boolean };
const scope = new AsyncLocalStorage<TraceScope>();

// Vitest sets the result before afterEach. Keep concurrent attempts and retries separate.
aroundEach((run, { task }) => scope.run({
  get cleanup() { return task.result?.state !== "run"; },
}, run));

// File hooks wrap nested suites too. Their beforeAll hooks are live, but afterAll
// and the cleanup callbacks returned by beforeAll must keep the original names.
function settingUp(suite: Readonly<RunnerTestSuite>): boolean {
  if (suite.result?.state !== "run" || suite.result.hooks?.afterAll) return false;
  return suite.result.hooks?.beforeAll === "run" || suite.tasks.some(task => task.type === "suite" && settingUp(task));
}

aroundAll(async (run, {}, file) => {
  const key = Symbol.for("pi-fabric.test-deletion-guard");
  const guard = (process as typeof process & { [key]?: { traceScope: () => TraceScope } })[key];
  if (!guard) throw new Error("Missing test deletion guard");
  // A loop started during collection has no suite store. Keep the worker's live
  // scope for those callbacks, rather than treating absence of a test as teardown.
  const workerScope = guard.traceScope;
  guard.traceScope = () => scope.getStore() ?? workerScope();
  try { await scope.run({ get cleanup() { return !settingUp(file); } }, run); }
  finally { guard.traceScope = workerScope; }
});
