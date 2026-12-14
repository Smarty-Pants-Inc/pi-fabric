// test-reason: the 4 min re-probe schedule and its exact probe times need a fake clock; the real-Pi providerdead harness proves the release end to end.
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as mainAgent from "../src/main-agent.js";
import { MainAgentController, type FabricMainProviderDeadEvent } from "../src/main-agent.js";

// An alarmed provider-dead hold is not terminal: while work is held, Main probes the provider
// with one held batch per re-probe interval. A still-dead provider stays held and alarmed (one
// alarm); a healthy one releases the held queue in order, once, with no operator input.
type Handler = (event: unknown, ctx: ExtensionContext) => unknown;
type CompactOptions = { onComplete?: (result: unknown) => void; onError?: (error: Error) => void };
const REPROBE_MS = 4 * 60_000;
const affinity = `409 ${JSON.stringify({ type: "error", error: { type: "invalid_request_error", message: "compaction_affinity_missing" } })}`;
const errorTurn = (errorMessage: string) => ({ message: { role: "assistant", stopReason: "error", errorMessage } });
const okTurn = { message: { role: "assistant", stopReason: "stop" } };
const from = (name: string) => ({ id: `agent-${name}`, name, kind: "agent" as const });

const setup = (flushMs: number) => {
  const handlers = new Map<string, Handler[]>();
  const sent: Array<{ message: { customType: string; content: string }; options: { deliverAs: string; triggerTurn: boolean } }> = [];
  const pi = {
    on: (name: string, fn: Handler) => {
      handlers.set(name, [...(handlers.get(name) ?? []), fn]);
      return () => handlers.set(name, (handlers.get(name) ?? []).filter((h) => h !== fn));
    },
    sendMessage: vi.fn((message, options) => { sent.push({ message, options }); }),
    sendUserMessage: vi.fn(),
    getThinkingLevel: () => "off",
  } as unknown as ExtensionAPI;
  const state = { idle: false, settling: false, promptPending: false };
  const compactions: CompactOptions[] = [];
  const ctx = {
    isIdle: () => state.idle,
    isSettling: () => state.settling,
    isPromptPending: () => state.promptPending,
    hasPendingMessages: () => false,
    signal: { aborted: false },
    hasUI: true,
    ui: { notify: vi.fn() },
    compact: vi.fn((options: CompactOptions) => { compactions.push(options); }),
  } as unknown as ExtensionContext;
  const alarms: FabricMainProviderDeadEvent[] = [];
  const main = new MainAgentController(pi, "session:root", true, "/tmp/project", "root", true,
    () => undefined, {}, (event) => { alarms.push(event); });
  main.attachFollowUpDrain(ctx, flushMs);
  const emit = (name: string, event: unknown = {}) => { for (const handler of handlers.get(name) ?? []) handler(event, ctx); };
  /** One run Main starts; it settles with the given turn and goes idle. */
  const run = (turn: unknown) => {
    state.idle = false;
    emit("agent_start");
    emit("turn_end", turn);
    state.idle = true;
    const outcome = (turn as { message: { stopReason: string } }).message.stopReason === "error" ? "error" : "completed";
    emit("agent_before_settle", { outcome });
    emit("agent_settled", { outcome });
  };
  /** Three unclassified failed runs in a row: the provider-dead alarm (smarty-dev#8742). */
  const alarmUnclassified = () => {
    for (let i = 0; i < 3; i++) run(errorTurn("upstream connection reset"));
    expect(main.providerDeadState).toMatchObject({ kind: "unclassified", phase: "alarmed", alarmed: true });
  };
  const deliver = (name: string, message: string, delivery: "followUp" | "steer" = "followUp") =>
    main.deliverAgent({ from: from(name), message, delivery });
  /** Every handed message body, oldest first. */
  const bodies = () => sent.flatMap(entry => entry.message.content.match(/MSG-[A-Za-z0-9-]+/g) ?? []);
  return { main, sent, state, ctx, emit, run, alarms, compactions, alarmUnclassified, deliver, bodies };
};

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval", "Date"] });
  vi.setSystemTime(new Date("2026-12-14T08:00:00Z"));
});
afterEach(() => { vi.clearAllTimers(); vi.useRealTimers(); });

describe("provider re-probe defaults", () => {
  it("names a 4-minute re-probe interval and a 4-minute retryable backoff cap", () => {
    expect((mainAgent as Record<string, unknown>).MAIN_PROVIDER_DEAD_REPROBE_MS).toBe(REPROBE_MS);
    expect((mainAgent as Record<string, unknown>).MAIN_PROVIDER_BACKOFF_CAP_MS).toBe(4 * 60_000);
  });
});

describe.each([120_000, 0])("Main provider-dead re-probe (flushMs=%s)", (flushMs) => {
  it("delivers held followUps and steers without operator input, in order and once, when the provider is healthy again", () => {
    const h = setup(flushMs);
    h.alarmUnclassified();
    const receipts = [
      h.deliver("a", "MSG-a1"), h.deliver("b", "MSG-b1"), h.deliver("a", "MSG-a2", "steer"), h.deliver("b", "MSG-b2"),
    ];
    for (const receipt of receipts) {
      expect(receipt).toMatchObject({ queued: true, triggered: false });
      expect(receipt.reason).toMatch(/^provider-dead \(unclassified\); 3 failures in a row, ops alarmed, held until /);
    }
    expect(h.sent).toHaveLength(0);
    // Exactly one probe at the interval, never before it.
    vi.advanceTimersByTime(REPROBE_MS - 1);
    expect(h.sent).toHaveLength(0);
    vi.advanceTimersByTime(1);
    expect(h.sent).toHaveLength(1);
    expect(h.sent[0]!.options.triggerTurn).toBe(true);
    expect(h.bodies()[0]).toBe("MSG-a1");
    expect(h.bodies()).not.toContain("MSG-a2");      // one batch only while the outcome is unknown
    // A message sent during the probe stays in Fabric, behind the held ones.
    const late = h.deliver("c", "MSG-c1");
    expect(late.triggered).toBe(false);
    // The provider answers: the incident ends and the rest goes at this run's settle, oldest first.
    h.run(okTurn);
    expect(h.main.providerDeadState).toBeUndefined();
    vi.advanceTimersByTime(25);
    expect(h.bodies()).toEqual(["MSG-a1", "MSG-b1", "MSG-a2", "MSG-b2", "MSG-c1"]);
    expect(h.main.queueDepth().pendingFollowUps).toBe(0);
    expect(h.alarms).toHaveLength(1);
    // Nothing is sent twice and no further probe follows.
    const sends = h.sent.length;
    vi.advanceTimersByTime(60 * 60_000);
    expect(h.sent).toHaveLength(sends);
    expect(h.bodies()).toEqual(["MSG-a1", "MSG-b1", "MSG-a2", "MSG-b2", "MSG-c1"]);
    h.main.closeFollowUpDrain();
  });

  it("keeps a still-dead provider held and alarmed, with exactly one probe per interval and no tight loop", () => {
    const h = setup(flushMs);
    h.alarmUnclassified();
    for (const name of ["s1", "s2", "s3", "s4"]) h.deliver(name, `MSG-${name}`, "steer");
    const probes: number[] = [];
    const start = Date.now();
    for (let probe = 1; probe <= 3; probe++) {
      vi.advanceTimersByTime(REPROBE_MS - 1);
      expect(h.sent).toHaveLength(probe - 1);
      vi.advanceTimersByTime(1);
      expect(h.sent).toHaveLength(probe);
      probes.push(Date.now() - start);
      // Still dead: the probe run fails the same way.
      h.run(errorTurn("upstream connection reset"));
      expect(h.main.providerDeadState).toMatchObject({ kind: "unclassified", phase: "alarmed", alarmed: true });
      expect(h.alarms).toHaveLength(1);
      const receipt = h.deliver("peer", `MSG-peer${probe}`);
      expect(receipt.triggered).toBe(false);
      expect(receipt.reason).toMatch(/ops alarmed, held until /);
      // The next probe is a full interval after this failure; nothing goes in between.
      vi.advanceTimersByTime(0);
      expect(h.sent).toHaveLength(probe);
    }
    expect(probes).toEqual([REPROBE_MS, 2 * REPROBE_MS, 3 * REPROBE_MS]);
    // The held probes went one at a time, oldest first; nothing was handed twice.
    expect(h.bodies()).toEqual(["MSG-s1", "MSG-s2", "MSG-s3"]);
    expect(h.compactions).toHaveLength(0);
    h.main.closeFollowUpDrain();
  });

  it("probes a non-retryable alarm too and releases the held work once the provider accepts it", () => {
    const h = setup(flushMs);
    h.emit("turn_end", errorTurn(affinity));
    h.state.idle = true;
    h.emit("agent_before_settle", { outcome: "error" });
    h.emit("agent_settled", { outcome: "error" });
    vi.advanceTimersByTime(0);
    expect(h.compactions).toHaveLength(1);
    h.emit("session_compact_failed", { reason: "manual", aborted: false, willRetry: false });
    expect(h.main.providerDeadState).toMatchObject({ kind: "non-retryable", phase: "alarmed", alarmed: true });
    h.deliver("a", "MSG-n1");
    h.deliver("a", "MSG-n2", "steer");
    vi.advanceTimersByTime(REPROBE_MS - 1);
    expect(h.sent).toHaveLength(0);
    vi.advanceTimersByTime(1);
    expect(h.bodies()).toEqual(["MSG-n1"]);
    h.run(okTurn);
    vi.advanceTimersByTime(25);
    expect(h.main.providerDeadState).toBeUndefined();
    expect(h.bodies()).toEqual(["MSG-n1", "MSG-n2"]);
    expect(h.alarms).toHaveLength(1);
    expect(h.compactions).toHaveLength(1);
    h.main.closeFollowUpDrain();
  });

  it("releases exactly one batch when a probe that came due during prompt preflight sees preflight end without a run", () => {
    const h = setup(flushMs);
    h.alarmUnclassified();
    h.deliver("a", "MSG-p1");
    h.deliver("b", "MSG-p2", "steer");
    // Prompt preflight is in progress when the probe comes due: nothing goes to Pi yet.
    vi.advanceTimersByTime(REPROBE_MS - 1_000);
    h.state.promptPending = true;
    vi.advanceTimersByTime(30_000);
    expect(h.sent).toHaveLength(0);
    // A new held delivery during preflight is an edge too; it does not jump the queue.
    expect(h.deliver("c", "MSG-p3").triggered).toBe(false);
    vi.advanceTimersByTime(30_000);
    expect(h.sent).toHaveLength(0);
    // Handled input or failed validation ends preflight with no run, settle or new input.
    h.state.promptPending = false;
    vi.advanceTimersByTime(25);
    expect(h.bodies()).toEqual(["MSG-p1"]);
    expect(h.sent[0]!.options.triggerTurn).toBe(true);
    // One attempt while its outcome is unknown: the rest stays held, nothing is resent.
    vi.advanceTimersByTime(3 * REPROBE_MS);
    expect(h.bodies()).toEqual(["MSG-p1"]);
    expect(h.main.queueDepth().pendingFollowUps).toBe(2);
    h.run(okTurn);
    vi.advanceTimersByTime(25);
    expect(h.main.providerDeadState).toBeUndefined();
    expect(h.bodies()).toEqual(["MSG-p1", "MSG-p2", "MSG-p3"]);
    expect(h.alarms).toHaveLength(1);
    h.main.closeFollowUpDrain();
  });

  it("re-arms the probe on a reattached binding instead of holding until operator input", () => {
    const h = setup(flushMs);
    h.alarmUnclassified();
    vi.advanceTimersByTime(60_000);
    h.main.attachFollowUpDrain(h.ctx, flushMs);
    expect(h.main.providerDeadState).toMatchObject({ phase: "alarmed" });
    expect(h.deliver("a", "MSG-r1").triggered).toBe(false);
    // A new binding waits one full interval from the attach, then probes.
    vi.advanceTimersByTime(REPROBE_MS - 1);
    expect(h.sent).toHaveLength(0);
    vi.advanceTimersByTime(1);
    expect(h.bodies()).toEqual(["MSG-r1"]);
    expect(h.sent[0]!.options.triggerTurn).toBe(true);
    expect(h.alarms).toHaveLength(1);
    h.main.closeFollowUpDrain();
  });

  it("does not probe while nothing is held, and an operator halt cancels the probe", () => {
    const idle = setup(flushMs);
    idle.alarmUnclassified();
    vi.advanceTimersByTime(10 * REPROBE_MS);
    expect(idle.sent).toHaveLength(0);
    idle.main.closeFollowUpDrain();

    const halted = setup(flushMs);
    halted.alarmUnclassified();
    halted.deliver("a", "MSG-h1");
    halted.main.halt();
    vi.advanceTimersByTime(10 * REPROBE_MS);
    expect(halted.sent.filter(entry => entry.options.triggerTurn)).toHaveLength(0);
    halted.main.closeFollowUpDrain();
  });
});
