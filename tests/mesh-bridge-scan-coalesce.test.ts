import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { BridgeChange } from "../src/mesh/change-notifier.js";
import { meshStateBusyFrom } from "../src/mesh/state-backend.js";
import type { MeshIdentity } from "../src/mesh/store.js";
import { writeHostLease } from "../src/topology/host-leases.js";
import { createHash } from "node:crypto";

// The real watchBridgeStore still runs; the seam only records the bridge's notification callback so a
// burst of separate fs notifications can be delivered deterministically.
const notify: { current?: (kind: BridgeChange) => void } = {};
vi.mock("../src/mesh/change-notifier.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/mesh/change-notifier.js")>();
  return {
    ...actual,
    watchBridgeStore: (root: string, changed: (kind: BridgeChange) => void, failed: (error: Error) => void) => {
      notify.current = changed;
      return actual.watchBridgeStore(root, changed, failed);
    },
  };
});

const { StoreBridgeSide } = await import("../src/mesh/bridge.js");
const { MeshStore } = await import("../src/mesh/store.js");

const roots: string[] = [];
const cleanups: Array<() => void> = [];
afterEach(() => {
  vi.restoreAllMocks();
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
  for (const root of roots.splice(0)) fs.rmSync(root, { force: true, recursive: true });
  delete notify.current;
});

const immediate = () => new Promise<void>(resolve => setImmediate(resolve));
const macrotasks = async (n = 5, waitMs = 120) => {
  await new Promise(resolve => setTimeout(resolve, waitMs));
  for (let i = 0; i < n; i += 1) await immediate();
};
// Pure scan timing: event wakes and busy retries keep their original short waits.
const scanTasks = () => macrotasks(5, 1_020);

const subscribe = async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-coalesce-"));
  roots.push(root);
  const store = new MeshStore(path.join(root, "hub"), 64 * 1024, 2, { stateBackend: "sqlite" });
  cleanups.push(() => store.closeState());
  const side = new StoreBridgeSide(store, "far");
  const changes: BridgeChange[] = [];
  const failures: Error[] = [];
  const unsubscribe = side.subscribeChanges(kind => changes.push(kind), error => failures.push(error));
  cleanups.push(unsubscribe);
  // One stateRevision() per fenced capture attempt: each scan that proves its pre-lock snapshot.
  const scans = vi.spyOn(store, "stateRevision");
  const fire = notify.current!;
  expect(fire).toBeTypeOf("function");
  // Let the real watcher deliver the store setup's own notifications before counting.
  await new Promise(resolve => setTimeout(resolve, 1_030)); // Settle the new 1 s observer window, not 100 ms.
  await macrotasks();
  scans.mockClear();
  changes.length = 0;
  return { store, side, changes, failures, unsubscribe, scans, fire };
};

// Each fs.watch callback is a separate native callback: microtasks drain between them. `await
// Promise.resolve()` between notifications reproduces that (a microtask flush runs before it continues).
const burst = async (fire: (kind: BridgeChange) => void, n: number) => {
  for (let i = 0; i < n; i += 1) { fire("presence"); await Promise.resolve(); await Promise.resolve(); }
};

describe("pre-lock scan coalescing per notification burst", () => {
  it("scans once for N separate notifications of one burst, and observes the next burst", async () => {
    const f = await subscribe();
    await burst(f.fire, 20);
    await scanTasks();
    expect(f.scans.mock.calls.length).toBe(1);
    await burst(f.fire, 20);
    await scanTasks();
    expect(f.scans.mock.calls.length).toBe(2);
    expect(f.failures).toEqual([]);
  });

  it("coalesces notifications arriving while a scan runs into at most one trailing scan", async () => {
    const f = await subscribe();
    const revision = f.scans.getMockImplementation();
    let inside = 0;
    f.scans.mockImplementation(function (this: typeof f.store) {
      if (inside++ === 0) for (let i = 0; i < 10; i += 1) f.fire("presence");
      return revision ? revision.call(this) : (Object.getPrototypeOf(f.store) as typeof f.store).stateRevision.call(this);
    });
    await burst(f.fire, 10);
    await scanTasks();
    expect(f.scans.mock.calls.length).toBeLessThanOrEqual(2);
    expect(f.scans.mock.calls.length).toBeGreaterThanOrEqual(1);
  });

  it("forwards event notifications within the coalescing window, without a scan", async () => {
    const f = await subscribe();
    f.fire("events");
    f.fire("events");
    await macrotasks();
    expect(f.changes).toEqual(["events"]);
    expect(f.scans).not.toHaveBeenCalled();
  });

  it("classifies a burst's lease renewal before waking its events, so routed work refreshes authority", async () => {
    const f = await subscribe();
    const id = "session:lane-00000000";
    const identity: MeshIdentity = { id, name: "main", kind: "main", sessionId: "lane" };
    const now = Date.now();
    const lease = (expiresAt: number) => writeHostLease(f.store.root, { id, rootId: id, identityId: id, startedAt: now, updatedAt: Date.now(), expiresAt });
    await f.store.put({ key: `topology/hosts/${createHash("sha256").update(id).digest("hex")}`, identity,
      value: { format: 1, id, rootId: id, identity, startedAt: now, updatedAt: now, expiresAt: now + 10_000 } });
    lease(now + 10_000);
    await new Promise(resolve => setTimeout(resolve, 60));
    await scanTasks(); // Establish the native snapshot before testing renewal/event ordering.
    f.changes.length = 0;
    // A heartbeat renewal, then actual work: one poll phase delivers the lease directory and events notifications.
    lease(now + 12_000);
    f.fire("presence");
    await Promise.resolve();
    f.fire("events");
    expect(f.changes).toEqual([]);
    await macrotasks();
    expect(f.changes).toEqual(["lease", "events"]);
    await scanTasks(); // The promoted deadline must not classify the same extension twice.
    expect(f.changes).toEqual(["lease", "events"]);
    // Lease-only burst: classified as a lease change (half-lease batching in MeshBridge), no events wake.
    f.changes.length = 0;
    lease(now + 14_000);
    f.fire("presence");
    await scanTasks(); // Wait for classification; keep the event-window assertion above unchanged.
    expect(f.changes.filter(kind => kind !== "lease")).toEqual([]);
    expect(f.failures).toEqual([]);
  });

  it("does not invent a lease for pending state-only writes before events", async () => {
    const f = await subscribe();
    const identity: MeshIdentity = { id: "state-writer", name: "writer", kind: "agent" };
    await f.store.put({ key: "actors/registry/noise", identity, value: { activity: 1 } });
    f.fire("presence"); // state.db/WAL notifications do not establish any lease change.
    f.fire("events");
    await macrotasks();
    expect(f.changes).toEqual(["events"]);
    expect(f.scans).not.toHaveBeenCalled(); // State hints must retain the 1 s deadline.
    await scanTasks();
    expect(f.changes).toEqual(["events"]);
    expect(f.scans).toHaveBeenCalledTimes(1);
    expect(f.failures).toEqual([]);
  });

  it("keeps mirror-only renewal scans coalesced when events arrive", async () => {
    const f = await subscribe();
    const now = Date.now();
    const lease = (step: number) => writeHostLease(f.store.root, {
      id: "mirror-only", rootId: "mirror-only", identityId: "mirror-only",
      updatedAt: now + step, expiresAt: now + 10_000 + step, mirrorLease: 1,
      mirror: { remoteHost: "other", observedAt: now + step,
        sourceObservedAt: now + step, sourceUpdatedAt: now + step, sourceExpiresAt: now + 10_000 + step },
    });
    lease(0);
    f.fire("presence");
    await scanTasks();
    f.scans.mockClear();
    f.changes.length = 0;
    lease(1_000);
    f.fire("presence");
    f.fire("events");
    await macrotasks();
    expect(f.changes).toEqual(["events"]);
    expect(f.scans).not.toHaveBeenCalled();
    await scanTasks();
    expect(f.scans).toHaveBeenCalledTimes(1);
    expect(f.changes).toEqual(["events"]);
    expect(f.failures).toEqual([]);
  });

  it("does not hold events behind a busy scan's backoff", async () => {
    const f = await subscribe();
    const real = (Object.getPrototypeOf(f.store) as typeof f.store).stateRevision;
    let busy = true;
    f.scans.mockImplementation(function (this: typeof f.store) {
      if (busy) throw meshStateBusyFrom("state.db", new Error("SQLITE_BUSY"));
      return real.call(this);
    });
    f.fire("presence");
    await scanTasks();
    expect(f.scans.mock.calls.length).toBe(1);
    f.fire("events");
    await new Promise(resolve => setTimeout(resolve, 10));
    expect(f.changes).toEqual(["events"]);
    expect(f.scans.mock.calls.length).toBe(1);
    busy = false;
  });

  it("does no work for a queued scan after unsubscribe", async () => {
    const f = await subscribe();
    const presence = vi.spyOn(f.side, "presence");
    f.fire("presence");
    f.unsubscribe();
    await scanTasks();
    expect(f.scans).not.toHaveBeenCalled();
    expect(presence).not.toHaveBeenCalled();
    expect(f.changes).toEqual([]);
  });

  it("keeps busy retry to one backoff timer while a burst arrives during the wait", async () => {
    const f = await subscribe();
    let busy = true;
    const real = (Object.getPrototypeOf(f.store) as typeof f.store).stateRevision;
    f.scans.mockImplementation(function (this: typeof f.store) {
      if (busy) throw meshStateBusyFrom("state.db", new Error("SQLITE_BUSY"));
      return real.call(this);
    });
    const timers = vi.spyOn(globalThis, "setTimeout");
    f.fire("presence");
    await scanTasks();
    expect(f.scans.mock.calls.length).toBe(1);
    const scheduled = timers.mock.calls.length;
    expect(scheduled).toBeGreaterThanOrEqual(1);
    await burst(f.fire, 20);
    await immediate();
    // Notifications during the backoff wait neither scan nor add timers.
    expect(f.scans.mock.calls.length).toBe(1);
    expect(timers.mock.calls.length).toBe(scheduled);
    busy = false;
    await new Promise(resolve => setTimeout(resolve, 150));
    await macrotasks();
    expect(f.scans.mock.calls.length).toBe(2);
    expect(f.failures).toEqual([]);
  });
});
