import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { setTimeout as realSetTimeout, clearTimeout as realClearTimeout } from "node:timers";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai";
import {
  createAgentSession,
  DefaultResourceLoader,
  ModelRuntime,
  SessionManager,
  SettingsManager,
  type ExtensionAPI,
  type ExtensionContext,
} from "@earendil-works/pi-coding-agent";
import { describe, expect, it, vi } from "vitest";
import { FOLLOW_UP_LIMITS, MainAgentController } from "../src/main-agent.js";
import { registerMainProviderRecovery } from "../src/main-provider-recovery.js";
import { createKeptTraceDirectory } from "./helpers/crash-evidence.js";

const from = { id: "session:peer", name: "peer", kind: "main" as const };
const gate = () => {
  let resolve!: () => void;
  const promise = new Promise<void>(done => { resolve = done; });
  return { promise, resolve };
};
// Lifecycle hooks drive the fixture. This real-time deadline only bounds a missing event;
// advancing the provider deadline must not advance Pi's compaction or provider work.
const bounded = async <T>(promise: Promise<T>, label: string, deadlineMs = 2_000): Promise<T> => {
  let timer: ReturnType<typeof realSetTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_resolve, reject) => {
      timer = realSetTimeout(() => reject(new Error(`Timed out waiting for ${label}`)), deadlineMs);
    })]);
  } finally {
    if (timer) realClearTimeout(timer);
  }
};
// A state change with no lifecycle event of its own (Pi reports a pre-start rejection only to the
// SDK host): check it on real timers, bounded by the same real-time deadline.
const until = async (condition: () => boolean, label: string, deadlineMs = 2_000): Promise<void> => {
  let done = false;
  try {
    await bounded(new Promise<void>(resolve => {
      const check = (): void => { if (done) return; if (condition()) resolve(); else realSetTimeout(check, 5); };
      check();
    }), label, deadlineMs);
  } finally { done = true; }
};
type Details = { id: string; items?: Array<{ id: string }> };
const ids = (details: Details): string[] => (details.items ?? [details]).map(item => item.id);
type JournalItem = { id: string; handed?: boolean };

// Main rewrites its journal atomically, which the suite's deletion guard allows only in
// private temp. Keep the journal there while the case runs, then write a copy beside the
// kept Pi session (create-only, never replacing a file) before the private directory is removed.
const keepJournal = (root: string, traces: string) => {
  for (const name of fs.readdirSync(root)) {
    if (name.startsWith("followups.json")) fs.writeFileSync(path.join(traces, name), fs.readFileSync(path.join(root, name)), { flag: "wx" });
  }
};

const setup = async (flushMs: number, nativeRetries?: number) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "main-backoff-real-pi-"));
  const journal = path.join(root, "followups.json");
  const traces = createKeptTraceDirectory("main-backoff-real-pi");
  const manager = SessionManager.create(root, traces);
  const faux = fauxProvider();
  const modelRuntime = await ModelRuntime.create({ modelsPath: null, refreshOnCreate: false, authPath: path.join(root, "auth.json") });
  modelRuntime.registerNativeProvider(faux.provider);
  const preparing = gate(), preparation = gate(), completing = gate(), completion = gate();
  const retryStarted = gate(), retryResponse = gate();
  let settled = gate();
  const alarms: string[] = [];
  const handoffs: Array<{ ids: string[]; idle: boolean; triggerTurn: boolean | undefined }> = [];
  const releases: Array<{ until: string; messageIds: string[] }> = [];
  const inputs: string[] = [];
  const turns: string[] = [];
  const failures: Array<{ aborted: boolean }> = [];
  let main!: MainAgentController;
  let ctx!: ExtensionContext;
  let operation: AbortSignal | undefined;
  let starts = 0;
  let observeRetry = false;
  let failedAt = 0;
  const outcomes: string[] = [];
  const failedSettles = gate();
  const loader = new DefaultResourceLoader({
    cwd: root, agentDir: path.join(root, "agent"), noExtensions: true,
    noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
    extensionFactories: [{ name: "backoff-drain", factory: (pi: ExtensionAPI) => {
      pi.on("input", event => { inputs.push(event.source); });
      pi.on("agent_start", () => { starts++; });
      if (nativeRetries !== undefined) registerMainProviderRecovery(pi, { halted: () => false, report: async () => undefined });
      pi.on("turn_end", event => {
        if (event.message.role !== "assistant") return;
        turns.push(event.message.stopReason);
        if (event.message.stopReason === "error") failedAt = Date.now();
      });
      pi.on("session_compact_failed", event => { failures.push(event); });
      pi.on("session_start", (_event, context) => {
        ctx = context;
        // Observe, but always call through to Pi's actual native delivery implementation.
        const send = pi.sendMessage.bind(pi);
        vi.spyOn(pi, "sendMessage").mockImplementation((message, options) => {
          if (message.customType === "pi-fabric-agent-message") handoffs.push({
            ids: ids(message.details as Details), idle: ctx.isIdle(), triggerTurn: options?.triggerTurn,
          });
          return send(message, options);
        });
        main = new MainAgentController(pi, `session:${manager.getSessionId()}`, true, root, "root", true,
          event => { releases.push(event); }, {}, event => { alarms.push(event.cause); });
        main.attachFollowUpDrain(ctx, flushMs, journal);
        // Register AFTER Main so the real drain sees the operation signal first.
        pi.on("session_before_compact", async event => {
          operation = event.signal;
          preparing.resolve();
          await preparation.promise;
          return { compaction: { summary: "Seeded conversation summary", firstKeptEntryId: event.preparation.firstKeptEntryId,
            tokensBefore: event.preparation.tokensBefore } };
        });
        // Pi remains busy until all completion handlers return, not just Main's.
        pi.on("session_compact", async () => { completing.resolve(); await completion.promise; });
      });
    } }],
  });
  await loader.reload();
  const { session } = await createAgentSession({
    cwd: root, agentDir: path.join(root, "agent"), modelRuntime, model: faux.getModel(), resourceLoader: loader,
    sessionManager: manager, noTools: "all",
    settingsManager: SettingsManager.inMemory({ retry: { enabled: (nativeRetries ?? 0) > 0, maxRetries: nativeRetries ?? 0, baseDelayMs: 10 },
      compaction: { enabled: false, keepRecentTokens: 1 } }),
  });
  // Pi's isIdle can be true during settlement. Use the native event, dispatched
  // after the extension handlers, before asserting admission or disposing.
  session.subscribe(event => {
    if (event.type !== "agent_settled") return;
    outcomes.push(turns.at(-1)!);
    if (outcomes.length === 2) failedSettles.resolve();
    if (observeRetry) settled.resolve();
  });
  await session.bindExtensions({});
  let compacting: Promise<"completed" | "cancelled"> | undefined;
  const journalItems = (): JournalItem[] => fs.existsSync(journal) ? JSON.parse(fs.readFileSync(journal, "utf8")).items : [];
  const persisted = () => fs.readFileSync(manager.getSessionFile()!, "utf8").trim().split("\n")
    .map(line => JSON.parse(line) as { type: string; customType?: string; details?: Details })
    .filter(entry => entry.type === "custom_message" && entry.customType === "pi-fabric-agent-message")
    .flatMap(entry => ids(entry.details!));
  const deliver = (label: string) => main.deliverAgent({ from, message: `${label}: ${"x".repeat(40_000)}`,
    delivery: "followUp", deliveryId: label, ...(label === "newest" ? {} : { source: "fabric-host" }) });
  return {
    main, session, faux, journal, manager, preparing, preparation, completing, completion, retryStarted, retryResponse,
    handoffs, releases, inputs, turns, failures, journalItems, persisted, deliver,
    starts: () => starts,
    operation: () => operation,
    alarms, outcomes, failedSettles, failedAt: () => failedAt,
    observeDelivery: () => { settled = gate(); observeRetry = true; },
    async begin() {
      faux.setResponses([fauxAssistantMessage("first answer"), fauxAssistantMessage("second answer"),
        fauxAssistantMessage("", { stopReason: "error", errorMessage: "503 service unavailable" })]);
      await session.prompt("first question");
      await session.prompt("second question");
      await session.prompt("provider failure");
      expect(turns).toEqual(["stop", "stop", "error"]);
      expect(session.isIdle).toBe(true);
      expect(starts).toBe(3);
      // Only the retry clock is accelerated. All Pi hooks, native drains, provider
      // callbacks and the drain's idle interval continue to run on real async work.
      vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
      const oldest = deliver("oldest"), later = deliver("later");
      expect(oldest).toMatchObject({ triggered: false, reason: expect.stringContaining("provider-backoff until ") });
      expect(later).toMatchObject({ triggered: false, pendingFollowUps: 2 });
      expect(2 * 40_000).toBeGreaterThan(FOLLOW_UP_LIMITS.batchBytes);
      expect(journalItems().map(item => item.id)).toEqual([oldest.messageId, later.messageId]);
      expect(handoffs).toEqual([]);
      observeRetry = true;
      faux.appendResponses([async () => {
        retryStarted.resolve();
        await retryResponse.promise;
        return fauxAssistantMessage("retry recovered");
      }, fauxAssistantMessage("later handled"), fauxAssistantMessage("newest handled")]);
      compacting = session.compact().then(() => "completed" as const, error => {
        if (!(error instanceof Error) || error.message !== "Compaction cancelled") throw error;
        return "cancelled" as const;
      });
      await bounded(preparing.promise, "manual compaction preparation");
      expect(session.isIdle).toBe(false);
      // Parse the actual controller deadline rather than assuming setup took zero time.
      const deadline = Date.parse(oldest.reason!.replace("provider-backoff until ", ""));
      return { originalIds: [oldest.messageId, later.messageId], deadline };
    },
    async finishCompaction() {
      preparation.resolve();
      await bounded(completing.promise, "manual compaction completion handler");
      expect(session.isIdle).toBe(false);
      return () => { completion.resolve(); return bounded(compacting!, "manual compaction idle boundary"); };
    },
    async waitForRetrySettlement() { await bounded(settled.promise, "retry settlement"); await session.waitForIdle(); },
    async close() {
      main.closeFollowUpDrain();
      session.abortCompaction();
      preparation.resolve(); completion.resolve(); retryResponse.resolve();
      try {
        if (compacting) await bounded(compacting, "compaction teardown");
        await bounded(session.abort(), "session teardown");
      } finally {
        vi.useRealTimers();
        session.dispose();
        keepJournal(root, traces);
        // Only the private directory made by this fixture is removed.
        fs.rmSync(root, { recursive: true, force: true });
      }
    },
  };
};

// smarty-dev#25134: real Pi 1.1.0 and its Anthropic transport, not a synthetic assistant error.
// Normally only deadlines are accelerated. Set FABRIC_25134_WALL_CLOCK=1 to use real time too.
describe("connection recovery on a real Pi Main (#25134)", () => {
  const wallClock = process.env.FABRIC_25134_WALL_CLOCK === "1";
  it.each(["already queued", "followUp", "steer", "429 Retry-After"] as const)("restores delivery: %s", async delivery => {
    const rateLimit = delivery === "429 Retry-After";
    const useWallClock = wallClock && !rateLimit;
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "main-connection-real-pi-"));
    const agentDir = path.join(root, "agent");
    const traces = createKeptTraceDirectory("main-connection-real-pi");
    const manager = SessionManager.create(root, traces);
    const request = gate(), failed = gate(), recovered = gate();
    const errors: string[] = [];
    const handoffs: Array<{ at: number; ids: string[] }> = [];
    let main!: MainAgentController;
    let failedAt = 0;
    let lastTurn: string | undefined;
    let messageId: string | undefined;
    let body = "";
    let requestAt = 0;
    let requests = 0;
    const server = http.createServer((req, res) => {
      let input = "";
      req.setEncoding("utf8");
      req.on("data", chunk => { input += chunk; });
      req.on("end", () => {
        if (++requests === 1 && rateLimit) {
          res.writeHead(429, { "content-type": "application/json", "retry-after": "90" });
          res.end(JSON.stringify({ type: "error", error: { type: "rate_limit_error", message: "try again later" } }));
          return;
        }
        body = input;
        requestAt = Date.now();
        res.writeHead(200, { "content-type": "text/event-stream" });
        const ev = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
        ev("message_start", { message: { id: "msg_recovered", type: "message", role: "assistant", model: "offline-opus", content: [], stop_reason: null, usage: { input_tokens: 10, output_tokens: 1 } } });
        ev("content_block_start", { index: 0, content_block: { type: "text", text: "processed work" } });
        ev("content_block_stop", { index: 0 });
        ev("message_delta", { delta: { stop_reason: "end_turn" }, usage: { output_tokens: 1 } });
        ev("message_stop", {});
        res.end();
        request.resolve();
      });
    });
    const listen = (port: number) => new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(port, "127.0.0.1", () => { server.off("error", reject); resolve(); });
    });
    const closeServer = () => new Promise<void>(resolve => server.close(() => resolve()));
    await listen(0);
    const port = (server.address() as { port: number }).port;
    if (!rateLimit) await closeServer(); // The pinned client now gets a real ECONNREFUSED, not an HTTP error.
    const runtime = await ModelRuntime.create({ modelsPath: null, refreshOnCreate: false, authPath: path.join(root, "auth.json") });
    runtime.registerProvider("offline", { baseUrl: `http://127.0.0.1:${port}`, api: "anthropic-messages", apiKey: "offline",
      models: [{ id: "offline-opus", name: "Offline Opus", contextWindow: 200_000, maxTokens: 4096, reasoning: false, input: ["text"],
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 } }] });
    const deliver = (mode: "followUp" | "steer") => main.deliverAgent({ from, message: "resume queued work", delivery: mode, deliveryId: "resume-work" });
    const loader = new DefaultResourceLoader({ cwd: root, agentDir, noExtensions: true, noSkills: true,
      noPromptTemplates: true, noThemes: true, noContextFiles: true, extensionFactories: [{ name: "connection-recovery", factory: pi => {
        registerMainProviderRecovery(pi, { halted: () => false, report: async () => { failed.resolve(); },
          providerRetryHold: () => main.providerRetryHold?.() });
        pi.on("turn_end", event => {
          if (event.message.role !== "assistant") return;
          lastTurn = event.message.stopReason;
          if (lastTurn !== "error") return;
          errors.push(event.message.errorMessage ?? "");
          failedAt = Date.now();
          if (delivery === "already queued" && errors.length === 2) {
            const receipt = deliver("followUp");
            expect(receipt).toMatchObject({ triggered: false, pendingFollowUps: 1 });
            messageId = receipt.messageId;
          }
        });
        pi.on("session_start", (_event, context) => {
          const send = pi.sendMessage.bind(pi);
          vi.spyOn(pi, "sendMessage").mockImplementation((message, options) => {
            if (message.customType === "pi-fabric-agent-message" && options?.triggerTurn) {
              handoffs.push({ at: Date.now(), ids: ids(message.details as Details) });
            }
            return send(message, options);
          });
          main = new MainAgentController(pi, `session:${manager.getSessionId()}`, true, root, "root", true);
          main.attachFollowUpDrain(context, 120_000, path.join(root, "followups.json"));
        });
      } }] });
    await loader.reload();
    const { session } = await createAgentSession({ cwd: root, agentDir, modelRuntime: runtime,
      model: runtime.getPhysicalModel("offline", "offline-opus")!, resourceLoader: loader,
      sessionManager: manager, noTools: "all", settingsManager: SettingsManager.inMemory({
        retry: { enabled: false, provider: { maxRetries: rateLimit ? 1 : 0 } }, compaction: { enabled: false },
      }) });
    try {
      session.subscribe(event => { if (event.type === "agent_settled" && lastTurn === "stop") recovered.resolve(); });
      await session.bindExtensions({});
      if (!useWallClock) vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
      await bounded(session.prompt("start during the outage"), "first failed turn");
      if (rateLimit) {
        expect(errors).toEqual([expect.stringMatching(/^Server requested 90s retry delay \(max: 60s\)\. 429 /)]);
        const receipt = deliver("followUp");
        expect(receipt).toMatchObject({ triggered: false, reason: `provider-backoff until ${new Date(failedAt + 90_000).toISOString()}` });
        await vi.advanceTimersByTimeAsync(failedAt + 89_999 - Date.now());
        expect(handoffs).toEqual([]);
        expect(requests).toBe(1); // Neither a peer nor Fabric's separate one-shot retry bypasses Retry-After.
        await vi.advanceTimersByTimeAsync(1);
        await bounded(request.promise, "rate limit expiry request");
        await bounded(recovered.promise, "successful rate limit settlement");
        expect(handoffs).toEqual([{ at: failedAt + 90_000, ids: [receipt.messageId] }]);
        expect(body).toContain("resume queued work");
        expect(requests).toBe(2);
        return;
      }
      if (!useWallClock) await vi.advanceTimersByTimeAsync(1_000); // Existing one-shot Main recovery, not a fixture retry.
      await bounded(failed.promise, "BLOCKED after the second refused turn");
      await bounded(session.waitForIdle(), "failed Main idle");
      // Newer Pi includes the socket cause. Require two identical refusals on our own port.
      expect(["Connection error.", `Connection error.: connect ECONNREFUSED 127.0.0.1:${port}`]).toContain(errors[0]);
      expect(errors).toEqual([errors[0], errors[0]]);
      expect(body).toBe("");
      await listen(port);
      const restoredAt = Date.now();
      const receipt = delivery === "already queued" ? undefined : deliver(delivery);
      messageId ??= receipt?.messageId;
      if (!useWallClock) {
        if (!handoffs.length) await vi.advanceTimersByTimeAsync(60_000);
        // Observe the actual base retry too, so RED has a measured delay, not just a timeout.
        if (!handoffs.length) await vi.advanceTimersByTimeAsync(failedAt + 120_000 - Date.now());
      }
      await bounded(request.promise, "real HTTP request after the port reopened", useWallClock ? 60_000 : 2_000);
      await bounded(recovered.promise, "successful Pi settlement");
      expect(body).toContain("resume queued work");
      expect(handoffs.map(handoff => handoff.ids)).toEqual([[messageId]]);
      const elapsed = handoffs[0]!.at - restoredAt;
      console.info(`connection recovered (${delivery}, ${useWallClock ? "wall clock" : "controlled deadline"}): handoff ${elapsed} ms after reopen, HTTP ${requestAt - restoredAt} ms; ${receipt?.reason ?? "no new hold receipt"}`);
      if (delivery === "already queued") expect(elapsed).toBeLessThanOrEqual(60_000);
      else if (useWallClock) expect(receipt?.triggered).toBe(true);
      else expect(elapsed).toBe(0);
    } finally {
      main?.closeFollowUpDrain();
      vi.useRealTimers();
      await bounded(session.abort(), "connection session teardown");
      session.dispose();
      server.closeAllConnections();
      await closeServer();
      keepJournal(root, traces);
      fs.rmSync(root, { recursive: true, force: true });
    }
  }, wallClock ? 70_000 : 15_000);
});

it.each([
  ["OpenAI API error (503)", 60_000],
  ["OpenAI API error (503):", 60_000],
  ["cliproxyapi API error (400)", 60_000],
  ["Server requested 90s retry delay (max: 60s). cliproxyapi API error (400)", 90_000],
] as const)("keeps three %s failures on timed backoff in real Pi", async (errorMessage, initialDelay) => {
  const f = await setup(120_000);
  try {
    // The pinned SDK predates Pi's sanitized format. Replay its successor's terminal
    // messages through the real session, settlement hooks and timed inbox drain.
    f.faux.setResponses([
      ...Array.from({ length: 3 }, () => ({
        ...fauxAssistantMessage("", { stopReason: "error", errorMessage }),
        recovery: { retryable: true },
      })),
      fauxAssistantMessage("recovered"),
    ]);
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    await f.session.prompt("start during the outage");
    for (const delay of [initialDelay, 120_000, 240_000]) {
      const receipt = f.deliver(`retry-${delay}`);
      const until = new Date(f.failedAt() + delay).toISOString();
      expect.soft(f.alarms).toEqual([]);
      expect(receipt).toMatchObject({ triggered: false, reason: `provider-backoff until ${until}` });
      const before = f.handoffs.length;
      f.observeDelivery();
      vi.advanceTimersByTime(delay - 1);
      expect(f.handoffs).toHaveLength(before);
      vi.advanceTimersByTime(1);
      await f.waitForRetrySettlement();
      expect(f.releases.at(-1)).toEqual({ until, messageIds: [receipt.messageId] });
    }
    expect(f.outcomes).toEqual(["error", "error", "error", "stop"]);
    expect(f.alarms).toEqual([]);
  } finally { await f.close(); }
});

// smarty-dev#25671: an alarmed provider-dead hold probes the provider with one held batch. Both of
// Fabric's recovery hooks run here as extension.ts registers them: Main's drain and the one-shot
// continuation, wired to the same controller. Only the deadline clock is faked.
const AFFINITY_409 = `409 ${JSON.stringify({ type: "error", error: { type: "invalid_request_error", message: "compaction_affinity_missing" } })}`;
const REPROBE_MS = 4 * 60_000;
const alarmedSetup = async (flushMs: number) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "main-dead-probe-real-pi-"));
  const traces = createKeptTraceDirectory("main-dead-probe-real-pi");
  const manager = SessionManager.create(root, traces);
  const faux = fauxProvider();
  const modelRuntime = await ModelRuntime.create({ modelsPath: null, refreshOnCreate: false, authPath: path.join(root, "auth.json") });
  modelRuntime.registerNativeProvider(faux.provider);
  const alarmed = gate();
  const alarms: string[] = [];
  const handoffs: Array<{ at: number; ids: string[] }> = [];
  const continuations: number[] = [];
  const turns: string[] = [];
  const errors: string[] = [];
  let rejected = gate();
  let starts = 0;
  let failedAt = 0;
  let settled = gate();
  let main!: MainAgentController;
  const loader = new DefaultResourceLoader({
    cwd: root, agentDir: path.join(root, "agent"), noExtensions: true,
    noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
    extensionFactories: [{ name: "dead-probe", factory: (pi: ExtensionAPI) => {
      registerMainProviderRecovery(pi, { halted: () => false, report: async () => undefined,
        ownsNonRetryable: () => main.ownsProviderRecovery(), providerRetryHold: () => main.providerRetryHold() });
      pi.on("agent_start", () => { starts++; });
      pi.on("turn_end", event => {
        if (event.message.role !== "assistant") return;
        turns.push(event.message.stopReason);
        if (event.message.stopReason === "error") failedAt = Date.now();
      });
      // The recovery compaction fails (an extension veto): Main raises the provider-dead alarm.
      pi.on("session_before_compact", () => ({ cancel: true }));
      pi.on("session_start", (_event, context) => {
        const send = pi.sendMessage.bind(pi);
        vi.spyOn(pi, "sendMessage").mockImplementation((message, options) => {
          if (message.customType === "pi-fabric-agent-message" && options?.triggerTurn) {
            handoffs.push({ at: Date.now(), ids: ids(message.details as Details) });
          }
          if (message.customType === "pi-fabric-provider-retry") continuations.push(Date.now());
          return send(message, options);
        });
        main = new MainAgentController(pi, `session:${manager.getSessionId()}`, true, root, "root", true,
          undefined, {}, event => { alarms.push(event.cause); alarmed.resolve(); });
        main.attachFollowUpDrain(context, flushMs, path.join(root, "followups.json"));
      });
    } }],
  });
  await loader.reload();
  // Pi's own retry stays off until a case enables it, so the alarm itself is never retried natively.
  const settings = SettingsManager.inMemory({ retry: { enabled: false, maxRetries: 1, baseDelayMs: 10 },
    compaction: { enabled: false, keepRecentTokens: 1 } });
  let retrying = gate();
  let retryDelay = 0;
  const { session } = await createAgentSession({
    cwd: root, agentDir: path.join(root, "agent"), modelRuntime, model: faux.getModel(), resourceLoader: loader,
    sessionManager: manager, noTools: "all", settingsManager: settings,
  });
  session.subscribe(event => {
    if (event.type === "agent_settled") settled.resolve();
    if (event.type === "auto_retry_start") { retryDelay = event.delayMs; retrying.resolve(); }
  });
  // Only the SDK host sees a send Pi rejects while preparing its run (send_message).
  await session.bindExtensions({ onError: error => {
    errors.push(`${error.event}: ${error.error}`);
    if (error.event === "send_message") rejected.resolve();
  } });
  const deliver = (label: string, delivery: "followUp" | "steer" = "followUp") =>
    main.deliverAgent({ from, message: `${label}: held work`, delivery, deliveryId: label, source: "fabric-host" });
  const probeAt = (reason: string | undefined) =>
    Date.parse(/held until provider probe at (\S+) or owner input$/.exec(reason ?? "")?.[1] ?? "");
  return {
    main, session, faux, alarms, handoffs, continuations, turns, errors, deliver, probeAt,
    failedAt: () => failedAt,
    starts: () => starts,
    /** Pi's own retry (one attempt): Main sees a failed probe's turn_end, then Pi runs again with no new handoff. */
    enableNativeRetry() { settings.setRetryEnabled(true); },
    /** The next agent_settled (one per run, after Pi's own retries). */
    settledGate() { settled = gate(); return settled.promise; },
    /** Pi scheduled its retry delay on the faked clock: let exactly that delay pass. */
    async passNativeRetryDelay() {
      await bounded(retrying.promise, "Pi's native retry");
      retrying = gate();
      vi.advanceTimersByTime(retryDelay);
    },
    /**
     * Pi 1.10 rejects the next run during preparation, as main-provider-attempt-real-pi does on
     * unfenced hosts: the first branch read of its compaction check throws, before agent_start.
     */
    rejectNextRun() {
      rejected = gate();
      settings.setCompactionEnabled(true);
      vi.spyOn(manager, "getBranch").mockImplementationOnce(() => { throw new Error("branch read failed"); });
      return bounded(rejected.promise, "the pre-start rejection").finally(() => settings.setCompactionEnabled(false));
    },
    /** A non-retryable 409, then a failed recovery compaction: the alarmed hold, with no held work yet. */
    async alarm() {
      faux.setResponses([fauxAssistantMessage("first answer"), fauxAssistantMessage("second answer"),
        fauxAssistantMessage("", { stopReason: "error", errorMessage: AFFINITY_409 })]);
      await session.prompt("first question");
      await session.prompt("second question");
      await session.prompt("provider failure");
      await bounded(alarmed.promise, "the provider-dead alarm");
      await bounded(session.waitForIdle(), "alarmed Main idle");
      expect(main.providerDeadState).toMatchObject({ kind: "non-retryable", phase: "alarmed" });
      expect(alarms).toEqual(["compaction-failed"]);
      vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    },
    /** Advance the deadline clock to the next probe and let its real Pi run settle. */
    async probe(deadline: number, sends: () => number = () => handoffs.length) {
      const before = sends();
      vi.advanceTimersByTime(deadline - Date.now() - 1);
      expect(sends()).toBe(before);
      settled = gate();
      vi.advanceTimersByTime(1);
      expect(sends()).toBe(before + 1);
      await bounded(settled.promise, "probe settlement");
      await bounded(session.waitForIdle(), "probe idle");
    },
    async close() {
      main.closeFollowUpDrain();
      try { await bounded(session.abort(), "session teardown"); } finally {
        vi.useRealTimers();
        session.dispose();
        keepJournal(root, traces);
        fs.rmSync(root, { recursive: true, force: true });
      }
    },
  };
};

describe.each([120_000, 0])("alarmed provider-dead probe in real Pi with both recovery hooks (flushMs=%s)", flushMs => {
  it("a failed probe that took the last held batch is continued once at the next probe, and a healthy provider ends the alarm", async () => {
    const f = await alarmedSetup(flushMs);
    try {
      await f.alarm();
      const work = f.deliver("only-work");
      expect(work).toMatchObject({ queued: true, triggered: false });
      const deadline = f.probeAt(work.reason);
      // One re-probe interval after the alarm, which was raised just before the clock was faked.
      expect(deadline - Date.now()).toBeGreaterThan(REPROBE_MS - 2_000);
      expect(deadline - Date.now()).toBeLessThanOrEqual(REPROBE_MS);
      const calls = f.faux.state.callCount;
      // The probe meets a retryable 503: the hold, not a one-shot continuation, owns what happens next.
      f.faux.appendResponses([fauxAssistantMessage("", { stopReason: "error", errorMessage: "503 service unavailable" }),
        fauxAssistantMessage("provider healthy again")]);
      await f.probe(deadline);
      expect(f.handoffs.map(handoff => handoff.ids)).toEqual([[work.messageId]]);
      expect(f.faux.state.callCount).toBe(calls + 1);
      expect(f.main.providerDeadState).toMatchObject({ phase: "alarmed" });
      expect(f.main.queueDepth().pendingFollowUps).toBe(0);
      // Nothing is held, but the probe's work is unanswered in Pi's session. The one-shot hook (1 s
      // after this settle) stays out; the hold itself continues the turn one full interval later.
      const next = Date.now() + REPROBE_MS;
      await f.probe(next, () => f.continuations.length);
      expect(f.continuations).toEqual([next]);
      expect(f.handoffs).toHaveLength(1);
      expect(f.faux.state.callCount).toBe(calls + 2);
      expect(f.turns).toEqual(["stop", "stop", "error", "error", "stop"]);
      expect(f.main.providerDeadState).toBeUndefined();
      // The answered turn ends the incident: no further probe or continuation.
      vi.advanceTimersByTime(3 * REPROBE_MS);
      await bounded(f.session.waitForIdle(), "Main idle after recovery");
      expect(f.continuations).toEqual([next]);
      expect(f.faux.state.callCount).toBe(calls + 2);
      expect(f.alarms).toEqual(["compaction-failed"]);
    } finally { await f.close(); }
  });

  // Pi 1.10 reports a run it rejects while preparing only to the SDK host (send_message): no
  // agent_start, no settle. With no further input, Main must still see that end and probe again.
  it.each(["continuation", "held batch"] as const)("reconciles a %s probe that Pi rejects before its run starts and probes again with no further input", async rejectedProbe => {
    const f = await alarmedSetup(flushMs);
    try {
      await f.alarm();
      const work = f.deliver("only-work");
      let deadline = f.probeAt(work.reason);
      const calls = f.faux.state.callCount;
      let inContext = 0;
      const healthy = (context: { messages: unknown }) => {
        inContext = JSON.stringify(context.messages).split("only-work: held work").length - 1;
        return fauxAssistantMessage("provider healthy again");
      };
      const sends = rejectedProbe === "continuation" ? () => f.continuations.length : () => f.handoffs.length;
      if (rejectedProbe === "continuation") {
        // The batch probe meets a 503 and took the last held work: the next probe is a continuation.
        f.faux.appendResponses([fauxAssistantMessage("", { stopReason: "error", errorMessage: "503 service unavailable" }), healthy]);
        await f.probe(deadline);
        expect(f.handoffs.map(handoff => handoff.ids)).toEqual([[work.messageId]]);
        expect(f.main.queueDepth().pendingFollowUps).toBe(0);
        deadline = Date.now() + REPROBE_MS;
      } else f.faux.appendResponses([healthy]);
      const answered = f.faux.state.callCount, started = f.starts();
      expect(answered).toBe(calls + (rejectedProbe === "continuation" ? 1 : 0));
      const rejection = f.rejectNextRun();
      vi.advanceTimersByTime(deadline - Date.now() - 1);
      expect(sends()).toBe(0);
      vi.advanceTimersByTime(1);
      expect(sends()).toBe(1);
      await rejection;
      expect(f.errors).toEqual(["send_message: branch read failed"]);
      expect(f.starts()).toBe(started);
      expect(f.faux.state.callCount).toBe(answered);
      expect(f.main.providerDeadState).toMatchObject({ phase: "alarmed" });
      // Main sees Pi return to idle without starting that run: the probe is over, and the next one
      // is one full interval later. A rejected batch is back at the front of the hold.
      const rejectedAt = Date.now();
      await until(() => f.main.providerRetryHold()?.until === rejectedAt + REPROBE_MS, "the next probe after the rejection");
      expect(f.main.queueDepth().pendingFollowUps).toBe(rejectedProbe === "held batch" ? 1 : 0);
      await f.probe(rejectedAt + REPROBE_MS, sends);
      expect(sends()).toBe(2);
      if (rejectedProbe === "continuation") {
        expect(f.continuations).toEqual([deadline, rejectedAt + REPROBE_MS]);
        expect(f.handoffs).toHaveLength(1);
      } else {
        expect(f.continuations).toEqual([]);
        expect(f.handoffs.map(handoff => handoff.ids)).toEqual([[work.messageId], [work.messageId]]);
      }
      // The held work reaches the provider once, in the turn that ends the incident.
      expect(inContext).toBe(1);
      expect(f.faux.state.callCount).toBe(answered + 1);
      expect(f.main.providerDeadState).toBeUndefined();
      expect(f.main.queueDepth().pendingFollowUps).toBe(0);
      vi.advanceTimersByTime(3 * REPROBE_MS);
      await bounded(f.session.waitForIdle(), "Main idle after recovery");
      expect(sends()).toBe(2);
      expect(f.faux.state.callCount).toBe(answered + 1);
      expect(f.alarms).toEqual(["compaction-failed"]);
    } finally { await f.close(); }
  });

  // A refusal or Pi's explicit retry veto keeps the alarm, but the same context is not sent again
  // (src/main-provider-recovery.ts): only new actionable input, or owner input, makes the next request.
  it.each(["retry veto", "refusal"] as const)("keeps the alarm after a probe ended by a %s and never retries that context without new input", async ending => {
    const f = await alarmedSetup(flushMs);
    try {
      await f.alarm();
      const work = f.deliver("vetoed-work");
      const deadline = f.probeAt(work.reason);
      const calls = f.faux.state.callCount;
      // Pi's own shapes for a refusal and an explicit retry veto, as main-provider-attempt-real-pi uses.
      const ended = ending === "refusal" ? { ...fauxAssistantMessage("", { stopReason: "error" }), rawStopReason: "refusal" }
        : { ...fauxAssistantMessage("", { stopReason: "error" }), recovery: { retryable: false } };
      f.faux.appendResponses([ended, fauxAssistantMessage("provider healthy again")]);
      await f.probe(deadline);
      expect(f.handoffs.map(handoff => handoff.ids)).toEqual([[work.messageId]]);
      expect(f.faux.state.callCount).toBe(calls + 1);
      expect(f.main.providerDeadState).toMatchObject({ phase: "alarmed" });
      // Nothing is held and the refused context is not retried: no request over several intervals.
      vi.advanceTimersByTime(3 * REPROBE_MS);
      await bounded(f.session.waitForIdle(), "Main idle after the declined probe");
      expect(f.continuations).toEqual([]);
      expect(f.handoffs).toHaveLength(1);
      expect(f.faux.state.callCount).toBe(calls + 1);
      expect(f.main.providerDeadState).toMatchObject({ phase: "alarmed" });
      // New actionable input is the next probe: its probe is long due, so it goes at once.
      const fresh = f.deliver("fresh-work");
      expect(fresh).toMatchObject({ triggered: true });
      await bounded(f.session.waitForIdle(), "the fresh probe");
      expect(f.handoffs.map(handoff => handoff.ids)).toEqual([[work.messageId], [fresh.messageId]]);
      expect(f.continuations).toEqual([]);
      expect(f.faux.state.callCount).toBe(calls + 2);
      expect(f.main.providerDeadState).toBeUndefined();
      expect(f.alarms).toEqual(["compaction-failed"]);
    } finally { await f.close(); }
  });

  // The probe meets a 503 and Pi retries it on its own: the retry has no Fabric handoff of its own, so
  // its ending decides the probe's context. A refusal or veto ends the continuation; success ends the incident.
  it.each(["retry veto", "refusal", "recovery"] as const)("a probe's 503 followed by Pi's own retry ending in %s never resends that context without new input", async ending => {
    const f = await alarmedSetup(flushMs);
    try {
      await f.alarm();
      f.enableNativeRetry();
      const work = f.deliver("retried-work");
      const deadline = f.probeAt(work.reason);
      const calls = f.faux.state.callCount;
      const ended = ending === "refusal" ? { ...fauxAssistantMessage("", { stopReason: "error" }), rawStopReason: "refusal" }
        : ending === "retry veto" ? { ...fauxAssistantMessage("", { stopReason: "error" }), recovery: { retryable: false } }
        : fauxAssistantMessage("provider healthy again");
      f.faux.appendResponses([fauxAssistantMessage("", { stopReason: "error", errorMessage: "503 service unavailable" }), ended,
        fauxAssistantMessage("fresh work handled")]);
      const settled = f.settledGate();
      vi.advanceTimersByTime(deadline - Date.now());
      expect(f.handoffs.map(handoff => handoff.ids)).toEqual([[work.messageId]]);
      await f.passNativeRetryDelay();
      await bounded(settled, "retried probe settlement");
      await bounded(f.session.waitForIdle(), "retried probe idle");
      expect(f.turns.slice(3)).toEqual(["error", ending === "recovery" ? "stop" : "error"]);
      expect(f.faux.state.callCount).toBe(calls + 2);
      expect(f.main.queueDepth().pendingFollowUps).toBe(0);
      if (ending === "recovery") expect(f.main.providerDeadState).toBeUndefined();
      else expect(f.main.providerDeadState).toMatchObject({ phase: "alarmed" });
      // Nothing is held: no continuation and no provider request over several intervals.
      vi.advanceTimersByTime(3 * REPROBE_MS);
      await bounded(f.session.waitForIdle(), "Main idle after the retried probe");
      expect(f.continuations).toEqual([]);
      expect(f.handoffs).toHaveLength(1);
      expect(f.faux.state.callCount).toBe(calls + 2);
      if (ending !== "recovery") {
        expect(f.main.providerDeadState).toMatchObject({ phase: "alarmed" });
        // New actionable input is the next probe, and its success ends the alarm.
        const fresh = f.deliver("fresh-work");
        expect(fresh).toMatchObject({ triggered: true });
        await bounded(f.session.waitForIdle(), "the fresh probe");
        expect(f.handoffs.map(handoff => handoff.ids)).toEqual([[work.messageId], [fresh.messageId]]);
        expect(f.continuations).toEqual([]);
        expect(f.faux.state.callCount).toBe(calls + 3);
        expect(f.main.providerDeadState).toBeUndefined();
      }
      expect(f.alarms).toEqual(["compaction-failed"]);
    } finally { await f.close(); }
  });

  it("keeps a failed probe's 429 Retry-After as the next probe deadline through settle, on receipts", async () => {
    const f = await alarmedSetup(flushMs);
    try {
      await f.alarm();
      const first = f.deliver("steer-one", "steer"), second = f.deliver("steer-two", "steer");
      const deadline = f.probeAt(first.reason);
      expect(deadline - Date.now()).toBeGreaterThan(REPROBE_MS - 2_000);
      expect(deadline - Date.now()).toBeLessThanOrEqual(REPROBE_MS);
      f.faux.appendResponses([
        fauxAssistantMessage("", { stopReason: "error", errorMessage: `Server requested 600s retry delay (max: 60s). 429 ${JSON.stringify({ type: "error", error: { type: "rate_limit_error", message: "slow down" } })}` }),
        fauxAssistantMessage("provider healthy again"),
      ]);
      await f.probe(deadline);
      expect(f.handoffs.map(handoff => handoff.ids)).toEqual([[first.messageId]]);
      expect(f.main.providerDeadState).toMatchObject({ phase: "alarmed" });
      // The provider asked for 600 s: longer than the 240 s re-probe interval, and kept after settle.
      const retryAfter = f.failedAt() + 600_000;
      const receipt = f.deliver("after-429");
      expect(receipt).toMatchObject({ triggered: false });
      expect(receipt.reason).toMatch(/^provider-dead \(non-retryable: 409 invalid_request_error: compaction_affinity_missing\); ops alarmed, held until provider probe at /);
      expect(f.probeAt(receipt.reason)).toBe(retryAfter);
      await f.probe(retryAfter);
      expect(f.handoffs[1]).toEqual({ at: retryAfter, ids: [second.messageId] });
      expect(f.main.providerDeadState).toBeUndefined();
      expect(f.continuations).toEqual([]);
      expect(f.alarms).toEqual(["compaction-failed"]);
    } finally { await f.close(); }
  });
});

describe("new deliveries after the provider block notice in real Pi", () => {
  it.each([
    ["followUp", 0, "stop"], ["followUp", 3, "stop"], ["steer", 3, "stop"], ["followUp", 3, "error"],
  ] as const)("wakes once for a %s after two failed runs (%i Pi retries, delivery outcome %s)", async (delivery, nativeRetries, deliveryOutcome) => {
    const f = await setup(120_000, nativeRetries);
    try {
      const error = (errorMessage: string) => fauxAssistantMessage("", { stopReason: "error", errorMessage });
      let receivedWork = false;
      f.faux.setResponses([
        // Pi now classifies unstructured failures as retryable:false. Drive a
        // retryable outage through both full native retry budgets instead.
        ...Array.from({ length: 2 * (1 + nativeRetries) }, () => error("503 service unavailable")),
        context => {
          receivedWork = JSON.stringify(context.messages).includes("new actionable work");
          return deliveryOutcome === "error" ? error("Unstructured interruption") : fauxAssistantMessage("new delivery processed");
        },
      ]);
      await f.session.prompt("start work before the provider blip");
      await bounded(f.failedSettles.promise, "two failed settlements");
      await f.session.waitForIdle();
      expect(f.outcomes).toEqual(["error", "error"]);
      expect(f.faux.state.callCount).toBe(2 * (1 + nativeRetries));
      const blocked = () => f.session.messages.filter(message => message.role === "custom" &&
        message.customType === "pi-fabric-provider-blocked");
      expect(blocked()).toMatchObject([{ content: "BLOCKED: provider error: 503", display: true }]);
      expect(f.main.info(f.main.bindingContext()).pendingMessages).toBe(false);
      expect(f.session.isIdle).toBe(true);
      const beforeDelivery = f.starts();
      const settledAt = Date.now();
      vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
      // A host delivery exercises the full backoff even though a new peer could expedite it.
      const receipt = f.main.deliverAgent({ from, message: "new actionable work", delivery, deliveryId: "blocked-wake", source: "fabric-host" });
      expect(receipt).toMatchObject({ queued: true, triggered: false, pendingFollowUps: 1 });
      const deadline = Date.parse(receipt.reason!.replace("provider-backoff until ", ""));
      expect(deadline - f.failedAt()).toBeGreaterThanOrEqual(120_000);
      const latestDeadline = settledAt + 120_000;
      expect.soft(deadline - settledAt, "backoff for two final failed runs").toBeLessThanOrEqual(120_000);
      f.observeDelivery();
      vi.advanceTimersByTime(Math.min(deadline, latestDeadline) - Date.now() - 1);
      expect(f.handoffs).toEqual([]);
      vi.advanceTimersByTime(1);
      await f.waitForRetrySettlement();
      expect(f.starts()).toBe(beforeDelivery + 1);
      expect(f.handoffs).toEqual([{ ids: [receipt.messageId], idle: true, triggerTurn: true }]);
      expect(f.persisted()).toEqual([receipt.messageId]);
      expect(receivedWork).toBe(true);
      expect(f.outcomes).toEqual(["error", "error", deliveryOutcome]);
      expect(blocked()).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1_800_000);
      expect(f.faux.state.callCount).toBe(2 * (1 + nativeRetries) + 1);
    } finally { await f.close(); }
  });
});

describe.each([0, 120_000])("Main provider backoff in real Pi (flushMs=%s)", flushMs => {
  it("waits past the retry deadline for compaction idle, then runs every byte-split original exactly once in FIFO order", async () => {
    const f = await setup(flushMs);
    try {
      const { originalIds, deadline } = await f.begin();
      vi.advanceTimersByTime(deadline - Date.now() - 1);
      expect(f.handoffs).toEqual([]);
      vi.advanceTimersByTime(2);
      expect(f.session.isIdle).toBe(false);
      expect.soft(f.handoffs, "the deadline must not hand work to busy Pi").toEqual([]);
      expect.soft(f.releases, "no provider wake is released before idle").toEqual([]);
      expect.soft(f.main.queueDepth().pendingFollowUps).toBe(2);
      expect.soft(f.journalItems().every(item => !item.handed), "busy work remains held, not handed").toBe(true);
      // A fresh peer is also a public observation of the otherwise-private retry latch.
      const newest = f.deliver("newest");
      originalIds.push(newest.messageId);
      expect.soft(newest.reason, "no retry is in flight during manual compaction").not.toBe("provider-retry in flight");
      expect.soft(f.main.queueDepth().pendingFollowUps).toBe(3);
      const finish = await f.finishCompaction();
      expect.soft(f.handoffs, "later completion handlers still own the busy boundary").toEqual([]);
      expect(await finish()).toBe("completed");
      // No human prompt or stand-in settlement may rescue the queue.
      await bounded(f.retryStarted.promise, "oldest held item to start the actual retry");
      expect.soft(f.handoffs).toEqual([{ ids: [originalIds[0]], idle: true, triggerTurn: true }]);
      expect.soft(f.main.queueDepth().pendingFollowUps, "later FIFO batches wait for the real retry outcome").toBe(2);
      expect.soft(f.releases).toHaveLength(1);
      expect.soft(f.releases[0]?.messageIds).toEqual([originalIds[0]]);
      f.retryResponse.resolve();
      await f.waitForRetrySettlement();
      expect.soft(f.handoffs.flatMap(handoff => handoff.ids)).toEqual(originalIds);
      expect.soft(f.persisted(), "all originals must have native session-file receipts, once and in order").toEqual(originalIds);
      f.main.confirmInbox();
      expect.soft(f.journalItems(), "handoff alone cannot confirm the journal; native persistence can").toEqual([]);
      expect.soft(fs.existsSync(f.journal)).toBe(false);
      expect.soft(f.main.queueDepth().pendingFollowUps).toBe(0);
      expect.soft(f.faux.state.callCount).toBe(6);
      expect(f.inputs).toEqual(["interactive", "interactive", "interactive"]);
    } finally { await f.close(); }
  });

  it.each(["halt", "cancel"] as const)("retains the %s veto while manual compaction crosses the retry deadline", async veto => {
    const f = await setup(flushMs);
    try {
      const { originalIds, deadline } = await f.begin();
      if (veto === "halt") f.main.halt();
      else f.session.abortCompaction();
      if (veto === "cancel") expect(f.operation()?.aborted).toBe(true);
      vi.advanceTimersByTime(deadline - Date.now() + 1);
      expect.soft(f.handoffs, "a halted or cancelled operation cannot release a triggering retry").toEqual([]);
      expect.soft(f.releases).toEqual([]);
      f.preparation.resolve(); f.completion.resolve();
      // Completion or cancellation cannot be allowed to create a hidden provider run.
      f.retryResponse.resolve();
      await bounded(f.session.waitForIdle(), "vetoed compaction to become idle");
      await new Promise<void>(resolve => realSetTimeout(resolve, 75));
      expect.soft(f.starts()).toBe(3);
      expect.soft(f.faux.state.callCount).toBe(3);
      expect.soft(f.handoffs.every(handoff => handoff.triggerTurn === false)).toBe(true);
      expect.soft(f.releases).toEqual([]);
      const appended = f.persisted();
      const held = f.journalItems().filter(item => !item.handed).map(item => item.id);
      expect.soft([...appended, ...held].sort(), "veto retains every original as passive context or held work").toEqual([...originalIds].sort());
      if (veto === "halt") expect(JSON.parse(fs.readFileSync(`${f.journal}.delivered`, "utf8")).halted).toBe(true);
      else expect(f.failures).toMatchObject([{ aborted: true }]);
    } finally { await f.close(); }
  });
});
