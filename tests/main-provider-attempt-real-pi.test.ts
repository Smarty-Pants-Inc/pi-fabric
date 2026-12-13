import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai";
import {
  createAgentSession, DefaultResourceLoader, ModelRuntime, SessionManager, SettingsManager,
  type ExtensionContext,
} from "@earendil-works/pi-coding-agent";
import { describe, expect, it, vi } from "vitest";
import { MainAgentController } from "../src/main-agent.js";
import { registerMainProviderRecovery } from "../src/main-provider-recovery.js";
import { createKeptTraceDirectory } from "./helpers/crash-evidence.js";

const from = { id: "session:peer", name: "peer", kind: "main" as const };
const gate = () => {
  let resolve!: () => void;
  const promise = new Promise<void>(done => { resolve = done; });
  return { promise, resolve };
};

// Use the first peer wake after a connection error to put an actual retry into Pi.
// Only the provider is scripted: the extension runtime, queue and settlement are Pi's.
describe.each([0, 120_000])("Main provider attempt in real Pi (flushMs=%s)", flushMs => {
  it("delivers the first peer request once when two followUps overlap final settlement", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "main-overlap-"));
    const agentDir = path.join(root, "agent");
    const manager = SessionManager.create(root, createKeptTraceDirectory("main-provider-overlap"));
    const faux = fauxProvider();
    const modelRuntime = await ModelRuntime.create({ modelsPath: null, refreshOnCreate: false, authPath: path.join(root, "auth.json") });
    modelRuntime.registerNativeProvider(faux.provider);
    const body = "unique body of the first peer request";
    const occurrences: number[] = [];
    faux.setResponses([fauxAssistantMessage("", { stopReason: "error", errorMessage: "Connection error." }),
      ...Array.from({ length: 3 }, () => (context: { messages: unknown }) => {
        occurrences.push(JSON.stringify(context.messages).split(body).length - 1);
        return fauxAssistantMessage("peer work read");
      }),
    ]);
    const settling = gate(), release = gate();
    let main!: MainAgentController;
    let ctx!: ExtensionContext & { isSettling?: () => boolean };
    const loader = new DefaultResourceLoader({
      cwd: root, agentDir, noExtensions: true, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
      extensionFactories: [{ name: "provider-overlap", factory: pi => {
        registerMainProviderRecovery(pi, { halted: () => false, report: async () => undefined });
        pi.on("session_start", (_event, context) => {
          ctx = context;
          main = new MainAgentController(pi, `session:${manager.getSessionId()}`, true, root, manager.getSessionId());
          main.attachFollowUpDrain(ctx, flushMs, path.join(root, "followups.json"));
          // Run after Main has recorded the failure, but before Pi runs deferred sends.
          pi.on("agent_settled", async () => { settling.resolve(); await release.promise; });
        });
      } }],
    });
    await loader.reload();
    const { session } = await createAgentSession({
      cwd: root, agentDir, modelRuntime, model: faux.getModel(), resourceLoader: loader, sessionManager: manager,
      noTools: "all", settingsManager: SettingsManager.inMemory({ retry: { enabled: false }, compaction: { enabled: false } }),
    });
    const errors: string[] = [];
    const deliver = (label: string, message = label) => main.deliverAgent({
      from, message, delivery: "followUp", deliveryId: label, inboxReceipts: [`receipt:${label}`],
    });
    let run: Promise<unknown> | undefined;
    try {
      await session.bindExtensions({ onError: error => errors.push(error.event) });
      run = session.prompt("connection error on first request");
      await settling.promise;
      const first = deliver("peer-one", body);
      // Pi 1.1 accepts and defers this handoff without exposing it in either getter.
      // On newer hosts Main can see settlement and keeps the work itself.
      expect(ctx.isIdle()).toBe(true);
      expect(ctx.hasPendingMessages()).toBe(false);
      expect(first.triggered).toBe(!ctx.isSettling?.());
      const second = deliver("peer-two");
      expect(faux.state.callCount).toBe(1);
      release.resolve();
      await run;
      await session.waitForIdle();
      const third = deliver("peer-three-after-settle");
      await session.waitForIdle();
      expect(errors).toEqual([]);
      expect(occurrences.length).toBeGreaterThan(0);
      expect.soft(occurrences, "first peer body per provider request").toEqual(occurrences.map(() => 1));
      type Item = { id: string };
      const handoffs = SessionManager.open(manager.getSessionFile()!).getEntries().flatMap(entry =>
        entry.type === "custom_message" && entry.customType === "pi-fabric-agent-message"
          ? [entry.details as Item & { items?: Item[]; receipts?: string[] }] : []);
      const items = handoffs.flatMap(details => details.items ?? [details]);
      expect.soft(items.map(item => item.id)).toEqual([first.messageId, second.messageId, third.messageId]);
      expect.soft(handoffs.flatMap(details => details.receipts ?? [])).toEqual([
        "receipt:peer-one", "receipt:peer-two", "receipt:peer-three-after-settle",
      ]);
    } finally {
      release.resolve();
      await run?.catch(() => undefined);
      main?.closeFollowUpDrain();
      await session.abort();
      session.dispose();
      fs.rmSync(root, { recursive: true, force: true });
    }
  });

  it("keeps direct nextTurn messages out of peer runs across a cold reopen, then delivers them once in order", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "main-next-turn-"));
    const agentDir = path.join(root, "agent");
    const journal = path.join(root, "followups.json");
    const traces = createKeptTraceDirectory("main-next-turn");
    const errors: string[] = [];
    const run = async (manager: SessionManager, reopened: boolean) => {
      const faux = fauxProvider();
      const modelRuntime = await ModelRuntime.create({ modelsPath: null, refreshOnCreate: false, authPath: path.join(root, "auth.json") });
      modelRuntime.registerNativeProvider(faux.provider);
      let main!: MainAgentController;
      const loader = new DefaultResourceLoader({
        cwd: root, agentDir, noExtensions: true, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
        extensionFactories: [{ name: "next-user-turn", factory: pi => {
          pi.on("session_start", (_event, ctx) => {
            main = new MainAgentController(pi, `session:${manager.getSessionId()}`, true, root, manager.getSessionId());
            main.attachFollowUpDrain(ctx, flushMs, journal, 600, undefined, undefined, reopened);
          });
        } }],
      });
      await loader.reload();
      const { session } = await createAgentSession({
        cwd: root, agentDir, modelRuntime, model: faux.getModel(), resourceLoader: loader, sessionManager: manager,
        noTools: "all", settingsManager: SettingsManager.inMemory({ retry: { enabled: false }, compaction: { enabled: false } }),
      });
      const received: string[][] = [];
      faux.setResponses(Array.from({ length: 3 }, () => context => {
        received.push(JSON.stringify(context.messages).match(/deferred-[AB]/g) ?? []);
        return fauxAssistantMessage("handled");
      }));
      const queue = (label: string) => main.deliverAgent({ from, message: `deferred-${label}`, deliveryId: label,
        delivery: "nextTurn", triggerTurn: false });
      try {
        await session.bindExtensions({ onError: error => errors.push(error.event) });
        if (!reopened) await session.prompt("warm session");
        for (const label of ["A", "B"]) {
          const result = queue(label);
          expect(result.triggered).toBe(false);
          if (reopened) expect(result.duplicate).toBe(true);
        }
        const peer = main.deliverAgent({ from, message: "peer wake", delivery: "followUp", deliveryId: `peer-${reopened}` });
        expect(peer.triggered).toBe(true);
        await session.waitForIdle();
        expect(received).toEqual(reopened ? [[]] : [[], []]);
        const rows = JSON.parse(fs.readFileSync(journal, "utf8")).items;
        expect(rows).toMatchObject(["A", "B"].map(deliveryId => ({ deliveryId, deliverAs: "nextTurn", triggerTurn: false })));
        for (const row of rows) expect(row).not.toHaveProperty("handed");
        if (reopened) {
          await session.prompt("first user turn");
          await session.prompt("second user turn");
          expect(received).toEqual([[], ["deferred-A", "deferred-B"], ["deferred-A", "deferred-B"]]);
          expect(queue("A")).toMatchObject({ duplicate: true, triggered: false });
          expect(main.drainSnapshot()).toMatchObject({ held: 0, handed: 0 });
        }
        expect(errors).toEqual([]);
      } finally {
        main?.closeFollowUpDrain();
        await session.abort();
        session.dispose();
      }
    };
    const manager = SessionManager.create(root, traces);
    await run(manager, false);
    const file = manager.getSessionFile()!;
    await run(SessionManager.open(file, traces), true);
    const entries = SessionManager.open(file, traces).getEntries();
    expect(entries.flatMap(entry => entry.type === "custom_message" && entry.customType === "pi-fabric-agent-message"
      ? [(entry.details as { deliveryId: string }).deliveryId] : [])).toEqual(["peer-false", "peer-true", "A", "B"]);
  });

  it.each(["success", "abort", "refusal", "retryable:false", "pre-start rejection", "pre-start rejection with queued context"] as const)(
    "accepts the next followUp exactly once after %s", async ending => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "main-attempt-"));
      const agentDir = path.join(root, "agent");
      const journal = path.join(root, "followups.json");
      const manager = SessionManager.create(root, createKeptTraceDirectory("main-provider-attempt"));
      const faux = fauxProvider();
      const modelRuntime = await ModelRuntime.create({ modelsPath: null, refreshOnCreate: false, authPath: path.join(root, "auth.json") });
      modelRuntime.registerNativeProvider(faux.provider);
      const started = gate(), release = gate(), rejected = gate();
      let main!: MainAgentController;
      let ctx!: ExtensionContext;
      let starts = 0;
      const deliver = (label: string) => main.deliverAgent({
        from, message: label, delivery: "followUp", deliveryId: label, inboxReceipts: [`receipt:${label}`],
      });
      const preStart = ending.startsWith("pre-start rejection");
      let reopen: (() => void) | undefined;
      let unconfirmed = false;
      let queued: ReturnType<typeof deliver> | undefined;
      let held: ReturnType<typeof deliver> | undefined;
      let during: ReturnType<typeof deliver> | undefined;
      const persisted = () => manager.getEntries().flatMap(entry => {
        if (entry.type !== "custom_message" || entry.customType !== "pi-fabric-agent-message") return [];
        type Item = { id: string; deliveryId: string };
        const details = entry.details as Item & { items?: Item[]; triggerTurn: boolean };
        return (details.items ?? [details]).map(({ id, deliveryId }) => ({ id, deliveryId, triggerTurn: details.triggerTurn }));
      });
      let idleDuringSettle = false;
      const turns: unknown[] = [], settlements: boolean[] = [], errors: string[] = [];
      const loader = new DefaultResourceLoader({
        cwd: root, agentDir, noExtensions: true, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
        extensionFactories: [{ name: "provider-attempt", factory: pi => {
          registerMainProviderRecovery(pi, { halted: () => false, report: async () => undefined });
          pi.on("agent_start", () => { starts++; });
          pi.on("turn_end", event => { turns.push(event.message); });
          pi.on("agent_settled", event => {
            settlements.push(event.aborted);
            // Pi already reports idle while earlier settlement handlers run. That alone
            // cannot release another wake before Main has processed the final outcome.
            if (starts === 2 && !preStart && ending !== "success") {
              idleDuringSettle = ctx.isIdle();
              during = deliver("during settlement");
            }
          });
          pi.on("session_start", (_event, context) => {
            ctx = context;
            main = new MainAgentController(pi, `session:${manager.getSessionId()}`, true, root, manager.getSessionId());
            main.attachFollowUpDrain(ctx, flushMs, journal);
          });
        } }],
      });
      await loader.reload();
      const { session } = await createAgentSession({
        cwd: root, agentDir, modelRuntime, model: faux.getModel(), resourceLoader: loader, sessionManager: manager,
        // On Pi 1.2+ a custom turn checks compaction during guarded preparation.
        // Without that check the first branch read is selection recording, after
        // preparation has already consumed nextTurn and outside its error unwind.
        noTools: "all", settingsManager: SettingsManager.inMemory({ retry: { enabled: false }, compaction: { enabled: preStart } }),
      });
      try {
        await session.bindExtensions({ onError: error => {
          errors.push(`${error.event}: ${error.error}`);
          if (error.event === "send_message") rejected.resolve();
        } });
        vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
        faux.setResponses([fauxAssistantMessage("", { stopReason: "error", errorMessage: "Connection error." })]);
        await session.prompt("initial request");
        expect(turns).toMatchObject([{ stopReason: "error", errorMessage: "Connection error." }]);
        if (preStart) {
          if (ending === "pre-start rejection with queued context") {
            // A direct retry at the deadline, beside an unrelated handed message
            // in the journal. Only a user prompt may consume that nextTurn.
            queued = main.deliverAgent({ from, delivery: "nextTurn", triggerTurn: false,
              message: "queued for next prompt", deliveryId: "queued" });
            vi.setSystemTime(Date.now() + 30_000);
          }
          // Native admission fences reject sendCustomMessage, not the void pi.sendMessage
          // call. gateInputs keeps existing queued input; fenceInputs requires an empty queue.
          // On unfenced hosts, fail the first branch read before agent_start.
          const host = session as typeof session & { fenceInputs?: () => Promise<() => void>; gateInputs?: () => () => void };
          if (queued && host.gateInputs) reopen = host.gateInputs();
          else if (host.fenceInputs) reopen = await host.fenceInputs();
          else {
            // Only the SDK host observes this error. To the extension it looks just
            // like a deferred handoff, so the original must stay journalled.
            unconfirmed = true;
            vi.spyOn(manager, "getBranch").mockImplementationOnce(() => { throw new Error("branch read failed"); });
          }
        } else {
          faux.appendResponses([async () => {
            started.resolve();
            await release.promise;
            if (ending === "refusal") return { ...fauxAssistantMessage("", { stopReason: "error" }), rawStopReason: "refusal" };
            if (ending === "retryable:false") return { ...fauxAssistantMessage("", { stopReason: "error" }), recovery: { retryable: false } };
            return fauxAssistantMessage("retry response");
          }]);
        }
        const retry = deliver("first peer wake");
        expect(retry.triggered).toBe(true);
        if (preStart) {
          await rejected.promise;
          expect(ctx.isIdle()).toBe(true);
          expect(errors).toEqual([reopen ? expect.stringMatching(/^send_message: INPUT_ADMISSION_FENCED/) : "send_message: branch read failed"]);
          reopen?.();
          reopen = undefined;
          expect(starts).toBe(1);
          expect(settlements).toEqual([false]);
          expect(persisted()).toEqual([]);
          expect(main.drainSnapshot().handedIds).toEqual([...(queued ? [queued.messageId] : []), retry.messageId]);
        } else {
          await started.promise;
          expect(ctx.isIdle()).toBe(false);
          // The provider is blocked inside its second call. A real retry owns the run:
          // even another actionable peer must remain in Fabric, not Pi's continuation queue.
          held = deliver("work held behind the retry");
          expect(held).toMatchObject({ queued: true, triggered: false, reason: "provider-retry in flight", pendingFollowUps: 1 });
          expect(deliver("work held behind the retry")).toMatchObject({ messageId: held.messageId, duplicate: true, triggered: false });
          expect(main.drainSnapshot().heldIds).toEqual([held.messageId]);
          const items = JSON.parse(fs.readFileSync(journal, "utf8")).items as { id: string; handed?: boolean }[];
          expect(items.filter(item => !item.handed).map(item => item.id)).toEqual([held.messageId]);
          expect(session.agent.hasQueuedMessages()).toBe(false);
          expect(persisted()).toEqual([{ id: retry.messageId, deliveryId: "first peer wake", triggerTurn: true }]);
          expect(faux.state.callCount).toBe(2);
          let heldReceipts = 0;
          if (ending === "success") faux.appendResponses([context => {
            heldReceipts = JSON.stringify(context.messages).split("work held behind the retry").length - 1;
            return fauxAssistantMessage("held work handled");
          }]);
          const idle = ending === "abort" ? session.abort() : session.waitForIdle();
          release.resolve();
          await idle;
          expect(errors).toEqual([]);
          expect(settlements).toEqual([false, ending === "abort"]);
          expect(turns[1]).toMatchObject(ending === "abort" ? { stopReason: "aborted" }
            : ending === "refusal" ? { stopReason: "error", rawStopReason: "refusal" }
            : ending === "retryable:false" ? { stopReason: "error", recovery: { retryable: false } }
            : { stopReason: "stop" });
          if (ending === "success") {
            // No rescue input: one native continuation consumes the original, once.
            expect(heldReceipts).toBe(1);
            expect(faux.state.callCount).toBe(3);
            expect(main.queueDepth().pendingFollowUps).toBe(0);
          } else {
            expect(idleDuringSettle).toBe(true);
            expect(during).toMatchObject({ triggered: false, reason: "provider-retry in flight" });
            expect(starts).toBe(2);
          }
        }
        expect(ctx.isIdle()).toBe(true);
        expect(main.info(ctx).status).toBe("idle");
        let originals = 0, freshInContext = 0, heldInContext = 0;
        faux.appendResponses([context => {
          const messages = JSON.stringify(context.messages);
          originals = messages.split("first peer wake").length - 1;
          freshInContext = messages.split("fresh peer work").length - 1;
          heldInContext = messages.split("work held behind the retry").length - 1;
          return fauxAssistantMessage("handled");
        }]);
        const fresh = deliver("fresh peer work");
        expect(fresh.reason).not.toBe("provider-retry in flight");
        expect(fresh.triggered).toBe(true);
        await session.waitForIdle();
        expect(deliver("fresh peer work")).toMatchObject({ duplicate: true, triggered: false });
        expect(deliver("first peer wake")).toMatchObject({ duplicate: true, triggered: false });
        expect(freshInContext).toBe(1);
        expect.soft(originals, "original peer wake in provider context").toBe(unconfirmed ? 0 : 1);
        expect(heldInContext).toBe(preStart ? 0 : 1);
        expect(faux.state.callCount).toBe(preStart ? 2 : ending === "success" ? 4 : 3);
        // Abort and refusal must not launch an automatic retry. Those held originals
        // join the next permitted request as passive context, not a duplicate turn.
        expect.soft(persisted()).toEqual([
          ...(unconfirmed ? [] : [{ id: retry.messageId, deliveryId: "first peer wake", triggerTurn: !preStart }]),
          ...(held ? [{ id: held.messageId, deliveryId: "work held behind the retry", triggerTurn: ending === "success" }] : []),
          ...(during ? [{ id: during.messageId, deliveryId: "during settlement", triggerTurn: false }] : []),
          { id: fresh.messageId, deliveryId: "fresh peer work", triggerTurn: true },
        ]);
        const receipts = manager.getEntries().flatMap(entry => entry.type === "custom_message" && entry.customType === "pi-fabric-agent-message"
          ? (entry.details as { receipts?: string[] }).receipts ?? [] : []);
        expect.soft(receipts).toEqual(persisted().map(item => `receipt:${item.deliveryId}`));
        if (held) expect(deliver("work held behind the retry")).toMatchObject({ duplicate: true, triggered: false });
        main.confirmInbox();
        const unresolved = unconfirmed ? [retry.messageId] : [];
        expect.soft(main.drainSnapshot()).toMatchObject({ held: 0, handedIds: [...(queued ? [queued.messageId] : []), ...unresolved] });
        if (queued) {
          faux.appendResponses([fauxAssistantMessage("queued work handled")]);
          await session.prompt("consume nextTurn");
          expect(persisted().filter(item => item.deliveryId === "queued")).toEqual([
            { id: queued.messageId, deliveryId: "queued", triggerTurn: false },
          ]);
          main.confirmInbox();
          expect(main.drainSnapshot()).toMatchObject({ held: 0, handedIds: unresolved });
        }
        if (unconfirmed) {
          const items = JSON.parse(fs.readFileSync(journal, "utf8")).items;
          expect(items).toMatchObject([{ id: retry.messageId, handed: true, inboxReceipts: ["receipt:first peer wake"] }]);
        }
      } finally {
        reopen?.();
        release.resolve();
        main?.closeFollowUpDrain();
        vi.useRealTimers();
        await session.abort();
        session.dispose();
        fs.rmSync(root, { recursive: true, force: true });
      }
    },
  );
});
