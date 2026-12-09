import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { afterEach, describe, expect, it, vi } from "vitest";
import piFabric from "../src/index.js";
import { FabricState } from "../src/fabric-state.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { MeshStore, type MeshIdentity } from "../src/mesh/store.js";
import { RootInbox } from "../src/topology/root-inbox.js";

const me: MeshIdentity = { id: "session:busy-main", name: "Main", kind: "main" };
const peer: MeshIdentity = { id: "session:peer", name: "Peer", kind: "main" };
const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
  for (const close of cleanups.splice(0).reverse()) await close();
  vi.restoreAllMocks();
});

// Exercise the registered index hooks with a real durable cursor and canonical session receipts.
// FollowUps stay queued while steers keep the run alive, as in Pi's native agent loop.
const fixture = async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-index-root-inbox-"));
  cleanups.push(() => fs.rmSync(root, { recursive: true, force: true }));
  const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 500);
  let now = Date.now();
  const inbox = new RootInbox(mesh, me, () => [me.id], { now: () => now, steerGraceMs: 0 });
  cleanups.push(async () => { await inbox.close(); mesh.closeState(); });
  inbox.start();
  const entries: any[] = [];
  const queued: any[] = [];
  const sessionFile = path.join(root, "session.jsonl");
  fs.writeFileSync(sessionFile, JSON.stringify({ type: "session", id: "busy-main" }) + "\n");
  const append = (message: any) => {
    const entry = { type: "custom_message", ...message };
    entries.push(entry);
    fs.appendFileSync(sessionFile, JSON.stringify(entry) + "\n");
  };
  const handlers = new Map<string, Array<(event: any, context: ExtensionContext) => unknown>>();
  const fake = {
    hostCapabilities: { turnProvenance: 1, triggeredMessageQueuesBehindPreflight: true, promptPendingVisible: true },
    sendMessage: vi.fn((message: any, _options: any) => queued.push(message)),
    sendUserMessage: vi.fn(),
    events: { emit: vi.fn(), on: vi.fn(() => () => {}) },
    getActiveTools: vi.fn(() => []), getAllTools: vi.fn(() => []),
    registerCommand: vi.fn(), registerMessageRenderer: vi.fn(), registerTool: vi.fn(), setActiveTools: vi.fn(),
    on: (name: string, handler: (event: any, context: ExtensionContext) => unknown) => {
      handlers.set(name, [...(handlers.get(name) ?? []), handler]);
      return () => handlers.set(name, (handlers.get(name) ?? []).filter(h => h !== handler));
    },
  };
  const context = {
    cwd: root, hasUI: false, isIdle: () => false, hasPendingMessages: () => queued.length > 0,
    getContextUsage: () => undefined,
    sessionManager: { getSessionId: () => "busy-main", getSessionFile: () => sessionFile,
      getEntries: () => entries, getBranch: () => entries },
    ui: { notify: vi.fn(), setStatus: vi.fn() },
  } as unknown as ExtensionContext;
  vi.spyOn(FabricState.prototype, "initialized", "get").mockReturnValue(true);
  vi.spyOn(FabricState.prototype, "config", "get").mockReturnValue(DEFAULT_FABRIC_CONFIG);
  vi.spyOn(FabricState.prototype, "provisionalConfig").mockReturnValue(DEFAULT_FABRIC_CONFIG);
  const maybeCommit = vi.fn(async () => {});
  vi.spyOn(FabricState.prototype, "compact", "get").mockReturnValue({ maybeCommit } as any);
  const lifecycle = vi.spyOn(FabricState.prototype, "publishHostLifecycle").mockResolvedValue(undefined);
  const reconcile = vi.spyOn(FabricState.prototype, "nextRootInbox").mockImplementation((session, idle, options) =>
    idle ? inbox.wake(session, idle) : inbox.next(session, options));
  vi.spyOn(FabricState.prototype, "nextRecordsInboxMessage").mockResolvedValue(undefined);
  const consumed = vi.spyOn(FabricState.prototype, "consumeRootInbox").mockImplementation((ids, receipts) => inbox.consume(ids, receipts));
  await piFabric(fake as unknown as ExtensionAPI);
  const emit = async (name: string, event: any = {}) => {
    if (name === "before_agent_start") {
      event.systemPromptOptions ??= { sections: {} };
    }
    for (const handler of handlers.get(name) ?? []) await handler(event, context);
  };
  const consume = () => { for (const message of queued.splice(0)) append(message); };
  const work = async (text: string) => {
    const event = await mesh.publish({ from: peer, to: me.id, topic: "fleet.work.task", kind: "handoff", text });
    now = Math.max(now, event.createdAt + 1);
    return event;
  };
  const cursor = () => mesh.get(inbox.key, { fresh: true })!.value as any;
  const ids = () => entries.flatMap(entry => entry.details?.ids ?? []);
  const turn = (stopReason = "stop", preview = true) => emit("turn_end", {
    message: { role: "assistant", stopReason },
    ...(preview ? { context: { pendingMessages: queued.map(message => ({ role: "custom", ...message })) } } : {}),
  });
  // Pi's agent loop emits message_end for each queued message it injects into a turn. Here the
  // native append is lost (no canonical receipt): only the injection itself is observed.
  const injectUnconfirmed = async () => {
    for (const message of queued.splice(0)) await emit("message_end", { message: { role: "custom", ...message } });
  };
  const bindIdleWake = async () => {
    // The host can defer a triggered followUp without exposing it in hasPendingMessages().
    Object.assign(context, { isIdle: () => true, hasPendingMessages: () => false });
    let wake: (() => Promise<void>) | undefined;
    const boundary = new Error("idle test reached wake registration boundary");
    const bootstrap = vi.spyOn(FabricState.prototype, "bootstrap").mockResolvedValue(undefined);
    const registration = vi.spyOn(FabricState.prototype, "setRootInboxWake").mockImplementation(callback => {
      if (!callback) return;
      wake = callback;
      throw boundary; // No optional engines/watchers: this fixture owns the real durable inbox.
    });
    try { await expect(emit("session_start", { reason: "startup" })).rejects.toBe(boundary); }
    finally { bootstrap.mockRestore(); registration.mockRestore(); }
    cleanups.push(() => emit("session_shutdown", { reason: "exit" }));
    if (!wake) throw new Error("expected the registered idle inbox callback");
    return wake;
  };
  return { mesh, inbox, context, entries, fake, queued, emit, consume, injectUnconfirmed, consumed, work, cursor, ids, turn, reconcile,
    bindIdleWake, maybeCommit, lifecycle, advance: (ms: number) => { now += ms; } };
};

describe("index root inbox turn/settle reconciliation (#4313)", () => {
  // Keep reason: repeated idle notifications can issue many native carriers for one retained,
  // still-unreceived event; a visible host queue or canonical receipt masks this failure path.
  it("queues one retained event across 160 eligible idle wakes until native consumption, then admits a fresh id", async () => {
    const h = await fixture();
    const wake = await h.bindIdleWake();
    const retained = await h.work("retained while the native followUp is deferred");
    for (let notification = 0; notification < 160; notification++) await wake();
    expect(h.context.isIdle()).toBe(true);
    expect(h.context.hasPendingMessages()).toBe(false);
    expect(h.ids()).toEqual([]); // No canonical receipt can hide the idle queueing bug.
    expect(h.inbox.acked(retained.id, retained.sequence)).toBe(false);
    expect(h.cursor().pending.ids).toEqual([retained.id]);
    expect(h.queued.flatMap(message => message.details.ids)).toEqual([retained.id]);
    expect(h.fake.sendMessage.mock.calls[0]?.[1]).toMatchObject({ deliverAs: "followUp", triggerTurn: true });

    await h.injectUnconfirmed(); // Registered message_end consumes the actual issued carrier.
    expect(h.inbox.acked(retained.id, retained.sequence)).toBe(true);
    expect(h.cursor().pending).toBeUndefined();
    expect(h.ids()).toEqual([]);
    await wake();
    expect(h.queued).toEqual([]);
    const fresh = await h.work("different id must still wake Main");
    await wake();
    expect(h.queued.flatMap(message => message.details.ids)).toEqual([fresh.id]);
    await h.injectUnconfirmed();
    expect(h.inbox.acked(fresh.id, fresh.sequence)).toBe(true);
    await wake();
    expect(h.queued).toEqual([]);
  });

  it("releases an unreceived idle carrier at cancellation so the next prompt can receive it", async () => {
    const h = await fixture();
    const wake = await h.bindIdleWake();
    const retained = await h.work("cancelled before native consumption");
    await wake();
    expect(h.queued.flatMap(message => message.details.ids)).toEqual([retained.id]);
    h.queued.splice(0); // Host cancellation, not a native injection or canonical receipt.
    await h.turn("aborted"); // The registered commit-only reconciliation invalidates the lease.
    expect(h.queued).toEqual([]);
    expect(h.inbox.acked(retained.id, retained.sequence)).toBe(false);
    expect(h.cursor().pending.ids).toEqual([retained.id]);
    await h.emit("before_agent_start");
    expect(h.queued.flatMap(message => message.details.ids)).toEqual([retained.id]);
    await h.injectUnconfirmed();
    expect(h.inbox.acked(retained.id, retained.sequence)).toBe(true);
    expect(h.cursor().pending).toBeUndefined();
  });

  it("commits held work and receives later events over 50 steer-driven turns without a completed settle", async () => {
    const h = await fixture();
    const first = await h.work("initial batch");
    await h.emit("before_agent_start"); h.consume();
    const later = await h.work("arrived inside the run");
    h.reconcile.mockClear(); h.fake.sendMessage.mockClear();
    for (let turn = 0; turn < 50; turn++) {
      await h.turn();
      expect(h.cursor().after).toBeGreaterThanOrEqual(first.sequence);
      // Steering delays followUp consumption: reconciliation must not queue it 50 times.
      if (turn < 49) expect(h.ids()).toEqual([first.id]);
    }
    expect(h.reconcile).toHaveBeenCalledTimes(50);
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(1);
    expect(h.fake.sendMessage.mock.calls[0]?.[1]).toMatchObject({ deliverAs: "followUp", triggerTurn: true });
    // Once the followUp drain's rule says it is due, the queued carrier goes in as a steer, once.
    vi.spyOn(FabricState.prototype, "followUpDue").mockReturnValue(true);
    for (let turn = 0; turn < 3; turn++) await h.turn();
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(2);
    expect(h.fake.sendMessage.mock.calls[1]?.[1]).toMatchObject({ deliverAs: "steer" });
    h.queued.shift(); // The followUp copy waits for the run's end; Pi takes the steer now.
    h.consume();
    await h.turn();
    expect(h.cursor().pending).toBeUndefined();
    expect(h.ids()).toEqual([first.id, later.id]);
    expect(new Set(h.ids()).size).toBe(h.ids().length);
  });

  it("promotes a carrier held back behind an older followUp once the drain's own threshold has passed", async () => {
    const h = await fixture();
    await h.emit("before_agent_start");
    let clock = Date.now();
    vi.spyOn(Date, "now").mockImplementation(() => clock);
    vi.spyOn(FabricState.prototype, "followUpDue").mockImplementation(sentAt => clock - sentAt >= 1_000);
    // An older agent followUp that never flushes, whatever holds it.
    const held = vi.spyOn(FabricState.prototype, "flushFollowUpsDueThrough").mockReturnValue(1);
    await h.work("behind an older followUp");
    h.fake.sendMessage.mockClear();
    await h.turn(); // queued as a followUp
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(1);
    clock += 1_000; await h.turn(); // due, but held back behind the older followUp
    clock += 999; await h.turn();
    expect(held).toHaveBeenCalled();
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(1);
    clock += 1; await h.turn(); // held back for the drain's threshold: it goes anyway, once
    await h.turn();
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(2);
    expect(h.fake.sendMessage.mock.calls[1]?.[1]).toMatchObject({ deliverAs: "steer" });
  });

  it("releases every carrier held behind one stuck followUp after one threshold, not one after another", async () => {
    const h = await fixture();
    await h.emit("before_agent_start");
    let clock = Date.now();
    vi.spyOn(Date, "now").mockImplementation(() => clock);
    vi.spyOn(FabricState.prototype, "followUpDue").mockImplementation(sentAt => clock - sentAt >= 1_000);
    vi.spyOn(FabricState.prototype, "flushFollowUpsDueThrough").mockReturnValue(1);
    const events = [await h.work("first"), await h.work("second"), await h.work("third")];
    h.fake.sendMessage.mockClear();
    await h.turn(); // queued as followUps
    const sends = h.fake.sendMessage.mock.calls.length;
    clock += 1_000; await h.turn(); // all three due, all held back
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(sends);
    clock += 1_000; await h.turn(); // one threshold later, all three go
    const steered = h.fake.sendMessage.mock.calls.slice(sends).filter(call => call[1]?.deliverAs === "steer")
      .flatMap(call => (call[0] as { details: { ids: string[] } }).details.ids);
    expect(steered).toEqual(events.map(event => event.id));
  });

  it("restarts a held carrier's backstop while the older followUps drain, and fires it once they stop", async () => {
    const h = await fixture();
    await h.emit("before_agent_start");
    let clock = Date.now();
    vi.spyOn(Date, "now").mockImplementation(() => clock);
    vi.spyOn(FabricState.prototype, "followUpDue").mockImplementation(sentAt => clock - sentAt >= 1_000);
    const left = [4, 3, 2, 2, 2];
    vi.spyOn(FabricState.prototype, "flushFollowUpsDueThrough").mockImplementation(() => left.shift() ?? 2);
    await h.work("behind a draining queue");
    h.fake.sendMessage.mockClear();
    await h.turn(); // queued as a followUp
    clock += 1_000; await h.turn(); // due; four older followUps left
    clock += 900; await h.turn(); // three left: draining
    clock += 900; await h.turn(); // two left: draining, 1.8 s after the first hold
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(1);
    clock += 900; await h.turn(); // still two: stuck for 0.9 s
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(1);
    clock += 100; await h.turn(); // stuck for the threshold: it goes
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(2);
    expect(h.fake.sendMessage.mock.calls[1]?.[1]).toMatchObject({ deliverAs: "steer" });
  });

  it.each(["turn", "settle", "late-signal", "failed-read"])("redelivers a followUp cancelled before its receipt at an aborted %s", async boundary => {
    const h = await fixture();
    const first = await h.work("held");
    await h.emit("before_agent_start"); h.consume();
    const pending = await h.work("cancelled queued followUp");
    const abort = new AbortController();
    if (boundary === "late-signal") Object.assign(h.context, { signal: abort.signal });
    await h.turn();
    expect(h.queued.flatMap(message => message.details.ids)).toEqual([pending.id]);
    h.queued.splice(0); // Host cancellation is not a canonical session receipt.
    h.fake.sendMessage.mockClear();
    if (boundary === "failed-read") {
      h.reconcile.mockRejectedValueOnce(new Error("cursor unavailable during cancellation"));
      await h.emit("agent_settled", { outcome: "aborted" });
    } else if (boundary === "turn") await h.turn("aborted");
    else if (boundary === "settle") await h.emit("agent_settled", { outcome: "aborted" });
    else {
      abort.abort(); Object.assign(h.context, { signal: undefined });
      // Legacy Pi hides both the outcome and the finished run signal at settle.
      await h.emit("agent_settled");
    }
    expect(h.fake.sendMessage).not.toHaveBeenCalled();
    expect(h.cursor().after).toBe(first.sequence);
    expect(h.cursor().pending.ids).toEqual([pending.id]);
    const newer = await h.work("behind the cancelled batch");
    await h.emit("before_agent_start"); h.consume();
    // A new prompt may offer ranked tail work alongside the recovered prefix. Nothing was
    // retried by the aborted boundary above, and later turns must not repeat either action.
    expect(h.ids()).toEqual([first.id, pending.id, newer.id]);
    await h.turn(); h.consume(); await h.turn();
    expect(h.ids()).toEqual([first.id, pending.id, newer.id]);
    expect(h.cursor().pending).toBeUndefined();
    expect(new Set(h.ids()).size).toBe(3);
  });

  it.each([true, false])("expires a queued ID after more than one turn without a receipt or native queue evidence (preview=%s)", async preview => {
    const h = await fixture();
    await h.work("held"); await h.emit("before_agent_start"); h.consume();
    const pending = await h.work("lost queued followUp");
    await h.turn(); h.queued.splice(0);
    h.fake.sendMessage.mockClear();
    await h.turn("stop", preview);
    expect(h.fake.sendMessage).not.toHaveBeenCalled();
    await h.turn("stop", preview);
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(1);
    expect(h.queued.flatMap(message => message.details.ids)).toEqual([pending.id]);
    h.consume(); await h.turn();
    expect(h.cursor().pending).toBeUndefined();
  });

  it.each(["completed", "failed", "error", "aborted", "provider-blocked"])("reconciles a %s settle, committing held work without retrying unsuccessful runs", async outcome => {
    const h = await fixture();
    const first = await h.work("held before settle");
    await h.emit("before_agent_start"); h.consume();
    const later = await h.work("newer than the held batch");
    h.fake.sendMessage.mockClear();
    await h.emit("agent_settled", { outcome });
    expect(h.cursor().after).toBeGreaterThanOrEqual(first.sequence);
    if (outcome === "completed") {
      expect(h.queued.flatMap(message => message.details.ids)).toEqual([later.id]);
    } else {
      expect(h.cursor().pending).toBeUndefined();
      expect(h.fake.sendMessage).not.toHaveBeenCalled();
      // The commit-only settle did not admit or advance past the newer work.
      await h.emit("before_agent_start"); h.consume();
      expect(h.ids()).toEqual([first.id, later.id]);
    }
  });

  it("commits in finally even when another settle operation throws", async () => {
    const h = await fixture();
    const first = await h.work("held");
    await h.emit("before_agent_start"); h.consume();
    await h.work("must not retry a failed settle hook");
    h.fake.sendMessage.mockClear();
    h.maybeCommit.mockRejectedValueOnce(new Error("compact failed"));
    await expect(h.emit("agent_settled", { outcome: "completed" })).rejects.toThrow("compact failed");
    expect(h.cursor().pending).toBeUndefined();
    expect(h.cursor().after).toBe(first.sequence);
    expect(h.fake.sendMessage).not.toHaveBeenCalled();
  });

  it.each(["error", "aborted"])("commits a held batch at an %s turn boundary without triggering a turn", async reason => {
    const h = await fixture();
    await h.work("held"); await h.emit("before_agent_start"); h.consume();
    await h.work("not an automatic retry"); h.fake.sendMessage.mockClear();
    await h.turn(reason);
    expect(h.cursor().pending).toBeUndefined();
    expect(h.fake.sendMessage).not.toHaveBeenCalled();
  });

  it("reconciles even when turn lifecycle publication throws", async () => {
    const h = await fixture();
    await h.work("held"); await h.emit("before_agent_start"); h.consume();
    h.lifecycle.mockRejectedValueOnce(new Error("lifecycle failed"));
    await expect(h.turn()).resolves.toBeUndefined();
    expect(h.cursor().pending).toBeUndefined();
  });

  it("injects a batch into one turn only, even when the session file never confirms it (R-token-waste)", async () => {
    const h = await fixture();
    await h.work("held"); await h.emit("before_agent_start"); h.consume();
    const events = [];
    for (let index = 0; index < 20; index++) events.push(await h.work(`report ${index} ${"x".repeat(600)}`));
    h.fake.sendMessage.mockClear();
    await h.turn();
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(1);
    expect(h.queued.flatMap(message => message.details.ids)).toEqual(events.map(event => event.id));
    await h.injectUnconfirmed();
    expect(h.consumed).toHaveBeenCalledTimes(1);
    // Many later turns, with and without queue evidence, a completed settle and a new prompt.
    for (let turn = 0; turn < 6; turn++) await h.turn("stop", turn % 2 === 0);
    await h.emit("agent_settled", { outcome: "completed" });
    await h.emit("before_agent_start");
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(1);
    expect(h.queued).toEqual([]);
    expect(h.cursor().pending).toBeUndefined();
    expect(h.cursor().after).toBeGreaterThanOrEqual(events.at(-1)!.sequence);
  });

  it("publishes one wedge alarm for an old pending range while the Main takes turns", async () => {
    const h = await fixture();
    const event = await h.work("followUp delayed by steering");
    await h.emit("before_agent_start"); // Deliberately leave the batch unrecorded.
    h.advance(15 * 60_000 + 1);
    for (let turn = 0; turn < 4; turn++) await h.turn();
    const alarms = h.mesh.read({ after: 0, limit: 100, topic: "fleet.alarm.root-inbox" });
    expect(alarms).toHaveLength(1);
    expect(alarms[0]?.data).toMatchObject({ rootId: me.id, pending: { after: 0, through: event.sequence, ids: [event.id] } });
    expect(h.fake.sendMessage).toHaveBeenCalledTimes(1);
  });
});
