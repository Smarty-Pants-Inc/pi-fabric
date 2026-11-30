import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MeshBridge, StoreBridgeSide } from "../src/mesh/bridge.js";
import { BridgeDeliveryAgeMonitor } from "../src/mesh/bridge-delivery-age.js";
import type { BridgeChange } from "../src/mesh/change-notifier.js";
import { MeshStore, type MeshIdentity } from "../src/mesh/store.js";
import { writeParticipantFile } from "../src/topology/participant-files.js";

// catch: https://github.com/Smarty-Pants-Inc/smarty-dev/issues/21667
// The brief explicitly requests this real-store workload and regression coverage.
const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
  vi.useRealTimers();
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  vi.restoreAllMocks();
});
const until = async (check: () => boolean) => {
  const deadline = process.hrtime.bigint() + 30_000_000_000n;
  while (!check() && process.hrtime.bigint() < deadline) await sleep(5);
  expect(check()).toBe(true);
};
const fixture = async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-fanout-"));
  cleanups.push(() => fs.rmSync(root, { recursive: true, force: true }));
  const hub = new MeshStore(path.join(root, "hub"), 256 * 1024, 500);
  const far = new MeshStore(path.join(root, "far"), 256 * 1024, 500);
  cleanups.push(() => { hub.closeState(); far.closeState(); });
  const native = async (store: MeshStore, name: string) => {
    const id = `session:${name}-00000000`;
    const from: MeshIdentity = { id, name: "main", kind: "main", sessionId: name };
    const key = (family: string) => `topology/${family}/${createHash("sha256").update(id).digest("hex")}`;
    const now = Date.now();
    await store.put({ key: key("hosts"), identity: from, value: {
      format: 1, id, rootId: id, identity: from, startedAt: now, updatedAt: now, expiresAt: now + 600_000,
    } });
    writeParticipantFile(store.root, { key: key("participants"), version: 1, updatedAt: now, updatedBy: from, value: {
      format: 1, id, kind: "root", rootId: id, ownerHostId: id, ownerIdentityId: id,
      name, label: name.toUpperCase(), status: "idle", runner: "pi", transport: "host", capabilities: [],
      sessionId: name, startedAt: now, updatedAt: now, controlProtocol: "v1",
    } });
    return from;
  };
  const lead = await native(hub, "fanout-lead"), lane = await native(far, "fanout-lane");
  const local = new StoreBridgeSide(hub, "far"), remote = new StoreBridgeSide(far, "hub");
  const notices: Partial<Record<"local" | "remote", (kind: BridgeChange) => void>> = {};
  // Existing notification-test seam: deterministic per-append hints, real reads/ownership/writes.
  local.subscribeChanges = changed => { notices.local = changed; return () => { delete notices.local; }; };
  remote.subscribeChanges = changed => { notices.remote = changed; return () => { delete notices.remote; }; };
  const cursorPath = path.join(root, "cursor.json");
  const create = (fresh = false) => new MeshBridge({ localName: "hub", remoteName: "far",
    local: fresh ? new StoreBridgeSide(hub, "far") : local,
    remote: fresh ? new StoreBridgeSide(far, "hub") : remote, cursorPath, stopMs: 1_000 });
  const cursor = () => JSON.parse(fs.readFileSync(cursorPath, "utf8"));
  const launch = async () => {
    const bridge = create();
    let failure: unknown;
    const running = bridge.run().catch(error => { failure = error; });
    cleanups.push(async () => { await bridge.stop(); await running; });
    await until(() => fs.existsSync(cursorPath) && !!notices.remote);
    await sleep(30);
    return { bridge, running, failure: () => failure };
  };
  return { root, hub, far, local, remote, lead, lane, notices, cursorPath, cursor, create, launch };
};

describe("bridge per-event fan-out (#21667)", () => {
  it("measures 600 notifications with six addressed events and preserves their order", async () => {
    const f = await fixture();
    const live = await f.launch();
    const metric = () => ({ pages: 0, events: 0, resolveCalls: 0, checkpointWrites: 0, wallMs: 0, cpuMs: 0 });
    const directions = { toRemote: metric(), toLocal: metric() };
    const originalPhase = BridgeDeliveryAgeMonitor.prototype.drainPhase;
    vi.spyOn(BridgeDeliveryAgeMonitor.prototype, "drainPhase").mockImplementation(function (this: BridgeDeliveryAgeMonitor, direction, phase) {
      const end = originalPhase.call(this, direction, phase);
      if (phase === "resolveMs") directions[direction].resolveCalls++;
      if (phase !== "filterMs") return end;
      const start = performance.now(), cpu = process.cpuUsage();
      return () => {
        const used = process.cpuUsage(cpu);
        directions[direction].wallMs += performance.now() - start;
        directions[direction].cpuMs += (used.user + used.system) / 1_000;
        end();
      };
    });
    const originalPage = BridgeDeliveryAgeMonitor.prototype.drainPage;
    vi.spyOn(BridgeDeliveryAgeMonitor.prototype, "drainPage").mockImplementation(function (this: BridgeDeliveryAgeMonitor, direction, count) {
      directions[direction].pages++; directions[direction].events += count;
      return originalPage.call(this, direction, count);
    });
    let previous = f.cursor(), checkpointWrites = 0;
    const rename = fs.renameSync.bind(fs);
    vi.spyOn(fs, "renameSync").mockImplementation((source, destination) => {
      rename(source, destination);
      if (String(destination) !== f.cursorPath) return;
      checkpointWrites++;
      const next = f.cursor();
      for (const direction of ["toRemote", "toLocal"] as const) {
        if (JSON.stringify(next[direction]) !== JSON.stringify(previous[direction])) directions[direction].checkpointWrites++;
      }
      previous = next;
    });
    const publish = f.remote.publishWithReceipt.bind(f.remote);
    f.remote.publishWithReceipt = async (...args) => {
      const result = await publish(...args);
      f.notices.remote?.("events");
      return result;
    };
    const started = performance.now(), cpu = process.cpuUsage();
    const expected: string[] = [];
    for (let index = 0; index < 600; index++) {
      const across = index % 100 === 99;
      const event = await f.hub.publish({
        topic: index % 3 === 0 ? "fabric.control.command" : index % 3 === 1 ? "fabric.control.ack" : "fleet.work.lanes",
        kind: "ask", from: f.lead, to: across ? f.lane.id : index % 3 === 2 ? "factory" : f.lead.id,
        text: String(index), data: index % 3 === 0 ? { destinationRemoteHost: across ? "far" : null } : {},
      });
      if (across) expected.push(event.id);
      f.notices.local?.("events");
      // Separate event-loop turns, as independent native append notifications arrive in production.
      await sleep(1);
    }
    await until(() => f.cursor().toRemote.after === 600);
    await sleep(150);
    expect(live.failure()).toBeUndefined();
    const delivered = f.far.read({ after: 0, limit: 500 }).map(event => (event.data as { bridge: { id: string } }).bridge.id);
    expect(delivered).toEqual(expected);
    const used = process.cpuUsage(cpu);
    const report = { base: "b565b6c3", sourceSha256: createHash("sha256").update(fs.readFileSync("src/mesh/bridge.ts")).digest("hex"),
      workload: { events: 600, addressed: 6, localNotifications: 600,
      remoteNotifications: 6, appendSpacingMs: 1, store: f.hub.stateBackend, pageLimit: 500 },
      timingBasis: "direction wall/process-CPU summed over drain spans; overlapping spans are not exclusive CPU attribution; total includes append producer",
      checkpointBasis: "per direction counts physical writes changing that direction's cursor (including mark); checkpointWrites counts all physical cursor writes once",
      directions, checkpointWrites, totalWallMs: performance.now() - started, totalCpuMs: (used.user + used.system) / 1_000,
      forwardedExactlyInOrder: delivered.length };
    console.log("bridge-fanout-evidence", JSON.stringify(report));
    if (process.env.FANOUT_REPORT) fs.writeFileSync(process.env.FANOUT_REPORT, JSON.stringify(report, null, 2) + "\n");
    if (process.env.FANOUT_BASE !== "1") {
      expect(directions.toRemote.resolveCalls).toBeLessThanOrEqual(6);
      // Only the six destination appends may wake inbound: page + caught-up read.
      // Outbound page/write totals are measurements, not flaky host-speed budgets.
      expect(directions.toLocal.pages).toBeLessThanOrEqual(12);
    }
  }, 120_000); // Baseline deliberately measures the costly per-event path too.

  it("skips impossible topic/recipient pages without resolving membership", async () => {
    const f = await fixture();
    const bridge = f.create();
    await bridge.start();
    cleanups.push(() => bridge.stop());
    const owned = vi.spyOn(f.local, "owned");
    for (const input of [
      { topic: "fleet.work.lanes", to: "factory", data: {} },
      { topic: "fleet.work.lanes", to: f.lead.id, data: {} },
      { topic: "fabric.control.ack", to: f.lead.id, data: {} },
      { topic: "fabric.control.command", to: f.lead.id, data: { destinationRemoteHost: null } },
      { topic: "unrelated", to: f.lane.id, data: {} },
    ]) await f.hub.publish({ ...input, kind: "ask", from: f.lead });
    await bridge.step();
    expect(f.far.read()).toEqual([]);
    expect(owned).not.toHaveBeenCalled();
  }, 60_000);

  it("resets the 64-event discard checkpoint budget after each durable prefix", async () => {
    const f = await fixture();
    const bridge = f.create();
    await bridge.start();
    cleanups.push(() => bridge.stop());
    for (let offset = 0; offset < 130;) {
      const committed = await f.hub.publishBatch(Array.from({ length: Math.min(32, 130 - offset) }, () => ({
        topic: "fleet.work.lanes", kind: "ask", from: f.lead, to: f.lead.id,
      })));
      offset += committed.length;
    }
    // Isolate the event-count budget from slow filesystem waits; the separate
    // timer test covers the one-second bound with real stores and a fake clock.
    vi.spyOn(performance, "now").mockReturnValue(performance.now());
    const rename = vi.spyOn(fs, "renameSync");
    await bridge.step();
    expect(f.cursor().toRemote.after).toBe(130);
    expect(f.far.read()).toEqual([]);
    // Prefixes 64 and 128, page end 130, then the opposite recovery mark.
    expect(rename.mock.calls.filter(([, destination]) => String(destination) === f.cursorPath)).toHaveLength(4);
  }, 60_000);

  // Contract (pi-fabric#2040 review): both directions wake on the LEADING edge, so the
  // first hint reads at once (a fixed outbound delay stacked with the store observer's
  // window against the 150 ms directional watchdog on 2-CPU CI runners). A burst of 20
  // hints is still bounded: one leading pass, then at most one trailing pass, never 20.
  it("coalesces one notification burst into a leading pass and at most one trailing pass", async () => {
    const f = await fixture();
    const live = await f.launch();
    const local = vi.spyOn(f.local, "tail");
    await f.hub.publish({ topic: "fleet.work.lanes", kind: "ask", from: f.lead, to: "factory" });
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    for (let index = 0; index < 20; index++) {
      f.notices.local?.("events");
      await vi.advanceTimersByTimeAsync(1);
    }
    await until(() => local.mock.calls.length >= 2); // leading pass: page + caught-up read
    await vi.advanceTimersByTimeAsync(80);           // the window ends: one trailing pass
    await vi.advanceTimersByTimeAsync(500);
    const calls = local.mock.calls.length;
    expect(calls).toBeGreaterThanOrEqual(2);
    expect(calls).toBeLessThanOrEqual(4);
    await vi.advanceTimersByTimeAsync(500);
    expect(local.mock.calls.length).toBe(calls); // nothing recurring after the burst
    expect(live.failure()).toBeUndefined();
  }, 60_000);

  it("never wakes an empty inbound log for separate local append bursts", async () => {
    const f = await fixture();
    const live = await f.launch();
    const local = vi.spyOn(f.local, "tail"), remote = vi.spyOn(f.remote, "tail");
    for (let index = 0; index < 3; index++) {
      await f.hub.publish({ topic: "fleet.work.lanes", kind: "ask", from: f.lead, to: "factory" });
      f.notices.local?.("events");
      await until(() => local.mock.calls.length >= 2 * (index + 1));
    }
    expect(remote).not.toHaveBeenCalled();
    expect(live.failure()).toBeUndefined();
  }, 60_000);

  it("defers discard-only page checkpoints but durably advances within one second", async () => {
    const f = await fixture();
    await f.launch();
    const tail = vi.spyOn(f.local, "tail");
    const saved = fs.readFileSync(f.cursorPath, "utf8");
    await f.hub.publish({ topic: "unrelated", kind: "noise", from: f.lead });
    // Publication owns real admission timers; freeze only the bridge's subsequent
    // notification/flush scheduling, never an in-flight source writer.
    const sampledAt = Date.now(), monotonicAt = performance.now();
    vi.spyOn(performance, "now").mockImplementation(() => monotonicAt + Date.now() - sampledAt);
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    f.notices.local?.("events"); // leading-edge wake: the page is read at once
    await until(() => tail.mock.calls.length >= 2);
    await vi.advanceTimersByTimeAsync(999);
    expect(fs.readFileSync(f.cursorPath, "utf8")).toBe(saved);
    await vi.advanceTimersByTimeAsync(1);
    expect(f.cursor().toRemote.after).toBe(1);
    const after = fs.readFileSync(f.cursorPath, "utf8");
    await vi.advanceTimersByTimeAsync(1_100);
    expect(fs.readFileSync(f.cursorPath, "utf8")).toBe(after); // no recurring idle flush
  }, 60_000);

  it("forwards addressed events exactly once across restart with an unsaved discard-only suffix", async () => {
    const f = await fixture();
    const first = await f.launch();
    const addressed = await f.hub.publish({ topic: "fleet.work.lanes", kind: "ask", from: f.lead, to: f.lane.id });
    f.notices.local?.("events");
    await until(() => f.far.latestSequence() === 1 && f.cursor().toRemote.after === 1);
    await sleep(30);
    const tail = vi.spyOn(f.local, "tail");
    await f.hub.publish({ topic: "fleet.work.lanes", kind: "noise", from: f.lead, to: "factory" });
    const sampledAt = Date.now(), monotonicAt = performance.now();
    const clock = vi.spyOn(performance, "now").mockImplementation(() => monotonicAt + Date.now() - sampledAt);
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    f.notices.local?.("events");
    await vi.advanceTimersByTimeAsync(100);
    await until(() => tail.mock.calls.length >= 2); // suffix consumed, pending bounded flush
    expect(f.cursor().toRemote.after).toBe(1);
    vi.useRealTimers(); clock.mockRestore();
    await first.bridge.stop(); await first.running; // crash-equivalent: pending flush is cancelled
    const later = await f.hub.publish({ topic: "fleet.work.lanes", kind: "ask", from: f.lead, to: f.lane.id });
    const restarted = f.create(true); // fresh ownership/fence state, same durable stores/cursor
    await restarted.start(); await restarted.step(); await restarted.stop();
    const again = f.create(true);
    await again.start(); await again.step(); await again.stop();
    expect(f.far.read().map(event => (event.data as { bridge: { id: string } }).bridge.id)).toEqual([addressed.id, later.id]);
  }, 60_000);
});
