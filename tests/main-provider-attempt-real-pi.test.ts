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
  it.each(["success", "abort", "refusal", "retryable:false", "pre-start rejection"] as const)(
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
      const deliver = (label: string) => main.deliverAgent({ from, message: label, delivery: "followUp", deliveryId: label });
      const preStart = ending === "pre-start rejection";
      let reopen: (() => void) | undefined;
      let held: ReturnType<typeof deliver> | undefined;
      let during: ReturnType<typeof deliver> | undefined;
      const persisted = () => manager.getEntries().flatMap(entry => {
        if (entry.type !== "custom_message" || entry.customType !== "pi-fabric-agent-message") return [];
        const details = entry.details as { id: string; items?: { id: string }[]; triggerTurn: boolean };
        return (details.items ?? [details]).map(item => ({ id: item.id, triggerTurn: details.triggerTurn }));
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
        noTools: "all", settingsManager: SettingsManager.inMemory({ retry: { enabled: false }, compaction: { enabled: false } }),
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
          // Native admission fences reject sendCustomMessage, not the void pi.sendMessage
          // call. Pi 1.1.0 has no fence: fail its branch read before it acquires the run.
          const host = session as typeof session & { fenceInputs?: () => Promise<() => void> };
          if (host.fenceInputs) reopen = await host.fenceInputs();
          else vi.spyOn(manager, "getBranch").mockImplementationOnce(() => { throw new Error("branch read failed"); });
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
          expect(errors).toEqual([reopen ? expect.stringMatching(/^send_message: INPUT_ADMISSION_FENCED/) : "send_message: branch read failed"]);
          reopen?.();
          reopen = undefined;
          expect(starts).toBe(1);
          expect(settlements).toEqual([false]);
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
          expect(persisted()).toEqual([{ id: retry.messageId, triggerTurn: true }]);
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
        let seen = false, heldInContext = 0;
        faux.appendResponses([context => {
          const messages = JSON.stringify(context.messages);
          seen = messages.includes("fresh peer work");
          heldInContext = messages.split("work held behind the retry").length - 1;
          return fauxAssistantMessage("handled");
        }]);
        const fresh = deliver("fresh peer work");
        expect(fresh.reason).not.toBe("provider-retry in flight");
        expect(fresh.triggered).toBe(true);
        await session.waitForIdle();
        expect(deliver("fresh peer work")).toMatchObject({ duplicate: true, triggered: false });
        expect(seen).toBe(true);
        expect(heldInContext).toBe(preStart ? 0 : 1);
        expect(faux.state.callCount).toBe(preStart ? 2 : ending === "success" ? 4 : 3);
        // Abort and refusal must not launch an automatic retry. Those held originals
        // join the next permitted request as passive context, not a duplicate turn.
        expect(persisted()).toEqual([
          ...(held ? [{ id: retry.messageId, triggerTurn: true }, { id: held.messageId, triggerTurn: ending === "success" }] : []),
          ...(during ? [{ id: during.messageId, triggerTurn: false }] : []),
          { id: fresh.messageId, triggerTurn: true },
        ]);
        if (held) expect(deliver("work held behind the retry")).toMatchObject({ duplicate: true, triggered: false });
        main.confirmInbox();
        expect(main.drainSnapshot()).toMatchObject({ held: 0, handedIds: preStart ? [retry.messageId] : [] });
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
