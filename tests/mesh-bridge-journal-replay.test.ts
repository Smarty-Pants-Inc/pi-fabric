import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { expect, it, vi } from "vitest";
import { MeshBridge, type BridgePresence, type BridgeSide } from "../src/mesh/bridge.js";
import type { MeshEvent, MeshIdentity } from "../src/mesh/store.js";

it("replays an hour of the reported journal patterns across 12 bridges", async () => {
  // The incident supplied hourly counts, not raw logs. Reconstruct batches with
  // the same miss, drop, and partial-sync volumes and deterministic empty reads.
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-journal-replay-"));
  vi.useFakeTimers({ now: 1_800_000_000_000, toFake: ["Date", "setTimeout", "clearTimeout"] });
  vi.spyOn(performance, "now").mockReturnValue(0);
  const actor: MeshIdentity = { id: "session:replay-host", name: "replay", kind: "main" };
  const empty: BridgePresence = { hosts: [], participants: [], reserved: [] };
  const partial: BridgePresence = { ...empty, partial: true, droppedCount: 1,
    droppedReasons: [{ keyClass: "topology/participants", reason: "conflicting-copy", count: 1 }] };
  const counts = { miss: 0, summary: 0, drain: 0, partial: 0, refused: 0 };
  const ended = { partial: 0, refused: 0 };
  const bridges = Array.from({ length: 12 }, (_, index) => {
    let events: MeshEvent[] = [], sequence = 0, snapshot = empty;
    const side = (): BridgeSide => ({ latestSequence: async () => 0,
      read: async after => ({ events: [], through: after }), presence: async () => empty, owned: async () => empty,
      mirror: async () => {}, publish: async () => ({ sequence: 1 }),
      bridgedIds: async after => ({ ids: [], through: after, done: true }) });
    const remote: BridgeSide = { ...side(), presence: async () => snapshot,
      read: async after => ({ events: events.filter(event => event.sequence > after), through: sequence }) };
    const bridge = new MeshBridge({ localName: "hub", remoteName: `peer-${index}`, local: side(), remote,
      cursorPath: path.join(root, `${index}.json`), presenceMs: 7_200_000, log: line => {
        if (line.startsWith("bridge miss:")) counts.miss++;
        if (line.includes("events not addressed across")) counts.summary++;
        if (line.startsWith("bridge drain-time v1 ")) counts.drain++;
        if (line.startsWith("presence:") && line.includes("dropped records")) {
          counts.partial++;
          if (line.includes("; ended after ")) ended.partial++;
        }
        if (line.startsWith("toLocal: dropped fleet.work.lanes")) {
          counts.refused++;
          if (line.includes("; ended after ")) ended.refused++;
        }
      } });
    return { bridge, feed: async (misses: number, drop: boolean, presence?: BridgePresence) => {
      if (presence) { snapshot = presence; await bridge.syncPresence(); }
      events = Array.from({ length: misses + Number(drop) }, (_, index): MeshEvent => ({
        id: `event-${++sequence}`, sequence, createdAt: Date.now(), topic: "fleet.work.lanes", kind: "answer",
        from: actor, to: "nobody", verification: "mesh",
        ...(index === misses ? { data: { bridge: { from: "other", id: "echo" } } } : {}),
      }));
      expect(await bridge.step()).toMatchObject({ toLocal: 0, toRemote: 0, dropped: Number(drop) });
    } };
  });
  try {
    await Promise.all(bridges.map(({ bridge }) => bridge.start()));
    for (let slot = 0; slot < 60; slot++) {
      await Promise.all(bridges.map((peer, index) => {
        const sample = slot * 12 + index;
        return peer.feed(sample < 554 ? 5 : sample < 700 ? 4 : 0, sample < 175,
          sample < 320 ? partial : sample < 332 ? empty : undefined);
      }));
      await vi.advanceTimersByTimeAsync(60_000);
    }
    await Promise.all(bridges.map(({ bridge }) => bridge.stop()));
    // The same replay on origin/main: 5,989 lines (3,354 miss, 700 summary,
    // 1,440 drain for the two stepped directions, 320 partial, 175 refused).
    expect(counts).toEqual({ miss: 0, summary: 700, drain: 96, partial: 48, refused: 36 });
    expect(ended).toEqual({ partial: 12, refused: 12 });
  } finally {
    await Promise.all(bridges.map(({ bridge }) => bridge.stop()));
    vi.useRealTimers();
    vi.restoreAllMocks();
    fs.rmSync(root, { recursive: true, force: true });
  }
}, 45_000);

it("leaves unchanged presence renewal health quiet between reminders", async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-presence-info-"));
  vi.useFakeTimers({ now: 1_800_000_000_000, toFake: ["Date", "setTimeout", "clearTimeout"] });
  const lines: string[] = [];
  const empty = async (): Promise<BridgePresence> => ({ hosts: [], participants: [], reserved: [] });
  let notify: (() => void) | undefined;
  const side = (): BridgeSide => ({ latestSequence: async () => 0,
    read: async after => ({ events: [], through: after }), presence: empty, owned: empty,
    mirror: async () => {}, publish: async () => ({ sequence: 1 }),
    bridgedIds: async after => ({ ids: [], through: after, done: true }),
    subscribeChanges: changed => { notify = () => changed("presence"); return () => {}; } });
  const bridge = new MeshBridge({ localName: "hub", remoteName: "peer", local: side(), remote: side(),
    cursorPath: path.join(root, "cursor.json"), log: line => lines.push(line) });
  const running = bridge.run();
  try {
    await vi.advanceTimersByTimeAsync(0);
    const info = () => lines.filter(line => line.startsWith("presence INFO:"));
    expect(info()).toHaveLength(1);
    for (let slot = 1; slot < 60; slot++) {
      await vi.advanceTimersByTimeAsync(60_000);
      notify!();
      await vi.advanceTimersByTimeAsync(0);
    }
    expect(info()).toHaveLength(6);
    expect(info().every(line => line.includes("renewalAgeMs=0"))).toBe(true);
  } finally {
    await bridge.stop();
    await running;
    vi.useRealTimers();
    fs.rmSync(root, { recursive: true, force: true });
  }
});
