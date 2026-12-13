import { AsyncLocalStorage } from "node:async_hooks";
import { aroundEach, beforeAll } from "vitest";

// Only a running test needs to retire a live journal. Vitest sets the result
// before afterEach, and afterAll runs outside the attempt. Keep concurrent
// attempts separate. The fleet setup is also used by plain Node without Vitest.
type TraceScope = { refused: boolean; readonly cleanup: boolean };
const attempt = new AsyncLocalStorage<TraceScope>();
aroundEach((run, { task }) => attempt.run({
  refused: false,
  get cleanup() { return task.result?.state !== "run"; },
}, run));

beforeAll(() => {
  // Both setup files have finished by now, regardless of their import order.
  const key = Symbol.for("pi-fabric.test-deletion-guard");
  const guard = (process as typeof process & { [key]?: { traceScope: () => TraceScope } })[key];
  if (!guard) throw new Error("Missing test deletion guard");
  guard.traceScope = () => attempt.getStore() ?? { refused: false, cleanup: true };
});
