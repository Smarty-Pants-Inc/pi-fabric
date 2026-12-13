import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai";
import { createAgentSession, DefaultResourceLoader, ModelRuntime, SessionManager, SettingsManager } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";
import { describe, expect, it } from "vitest";
import { MainAgentController, type HeldAgentMessage } from "../src/main-agent.js";
import { appendDeliveryOutcome } from "../src/mesh/delivery-outcomes.js";
import { createKeptTraceDirectory } from "./helpers/crash-evidence.js";

// The crash cut is a durable Fabric handoff, with no live Pi queue in the new
// process. Drive the reopened session through actual Pi binding, turns and tools.
describe("Main startup after a lost volatile handoff (smarty-dev#25435)", () => {
  const uncertain = ["unknown outcome", "request recorded", "unflushed", "partial policy"];
  it.each(["lost", "drain off", "native outbox", "already appended", "halted", ...uncertain])("%s", async scenario => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "main-restart-"));
    const kept = createKeptTraceDirectory("main-restart");
    const journal = path.join(root, "main-followups", "journal.json");
    const counter = path.join(kept, "effects.jsonl");
    // Pi writes the session straight into the kept trace directory.
    const sessions = path.join(kept, "sessions");
    const original = SessionManager.create(root, sessions);
    if (scenario !== "unflushed") {
      original.appendMessage({ role: "user", content: "seed", timestamp: Date.now() });
      original.appendMessage(fauxAssistantMessage("ready"));
    }
    const sessionId = original.getSessionId();
    const id = `session:${sessionId}`;
    if (scenario === "request recorded") original.appendCustomEntry("pi-fabric.wake-cause", {
      cause: "followUp", from: { id: "session:peer", kind: "main", name: "peer" }, key: "delivery",
    });
    const item: HeldAgentMessage = {
      id: "handoff", message: "count once", from: { kind: "main", id: "session:peer", name: "peer" },
      sentAt: Date.now(), handed: true, deliveryId: "delivery",
      outcomeSend: { eventId: "event", from: "session:peer", to: id, mode: "followUp" },
    };
    if (scenario === "partial policy") item.triggerTurn = false;
    const details = { id: "batch", items: [{ id: item.id, deliveryId: item.deliveryId }] };
    const customType = "pi-fabric-agent-message";
    if (scenario === "native outbox") original.appendCustomEntry("pi.unsent-input", {
      mode: "steer", message: { role: "custom", customType, details, content: item.message, display: true, timestamp: Date.now() },
    });
    if (scenario === "already appended") original.appendCustomMessageEntry(customType, item.message, true, details);
    if (scenario === "unknown outcome") appendDeliveryOutcome(root, item.outcomeSend!, "unknown", "connection closed");
    fs.mkdirSync(path.dirname(journal));
    const before = JSON.stringify({ version: 1, items: [item] });
    fs.writeFileSync(journal, before);
    fs.writeFileSync(path.join(kept, "before.json"), before, { flag: "wx" });
    if (scenario === "halted") fs.writeFileSync(`${journal}.delivered`, JSON.stringify({ version: 1, ids: [], halted: true }));
    // Main rewrites its journal in private temp; keep a create-only copy on every exit.
    try {
      const wake = scenario === "lost" || scenario === "drain off";
      const faux = fauxProvider();
      const modelRuntime = await ModelRuntime.create({ modelsPath: null, refreshOnCreate: false, authPath: path.join(root, "auth.json") });
      modelRuntime.registerNativeProvider(faux.provider);
      faux.setResponses([
        ...(wake ? [fauxAssistantMessage(fauxToolCall("count_effect", {}), { stopReason: "toolUse" }), fauxAssistantMessage("counted")] : []),
        fauxAssistantMessage("independent response"),
      ]);
      const starts: string[] = [];
      const notifications: string[] = [];
      let main!: MainAgentController;
      const agentDir = path.join(root, "agent");
      const loader = new DefaultResourceLoader({
        cwd: root, agentDir, noExtensions: true, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
        extensionFactories: [{ name: "restart", factory: pi => {
          pi.registerTool({
            name: "count_effect", label: "counter", description: "append a counter row", parameters: Type.Object({}),
            execute: async call => {
              fs.appendFileSync(counter, `${JSON.stringify({ call })}\n`);
              return { content: [{ type: "text", text: "counted" }], details: {} };
            },
          });
          pi.on("message_start", ({ message }) => {
            if (message.role === "custom" && message.customType === customType) starts.push((message.details as { id: string }).id);
          });
          pi.on("session_start", (event, context) => {
            main = new MainAgentController(pi, id, true, root, sessionId);
            main.attachFollowUpDrain(context, scenario === "drain off" ? 0 : 60_000, journal, 600, undefined, undefined, event.reason === "startup");
          });
        } }],
      });
      await loader.reload();
      const file = original.getSessionFile()!;
      const { session } = await createAgentSession({
        cwd: root, agentDir, modelRuntime, model: faux.getModel(), tools: ["count_effect"], resourceLoader: loader,
        sessionManager: scenario === "unflushed" ? original : SessionManager.open(file, sessions),
        settingsManager: SettingsManager.inMemory({ compaction: { enabled: false } }),
      });
      try {
        await session.bindExtensions({ uiContext: { ...session.extensionRunner.getUIContext(), notify: text => notifications.push(text) } });
        await session.waitForIdle();
        expect(starts).toEqual(wake ? [item.id] : []);
        expect(faux.getPendingResponseCount()).toBe(1);
        if (uncertain.includes(scenario)) {
          expect(notifications.join(" ")).toContain("delivery is uncertain");
          expect(JSON.parse(fs.readFileSync(journal, "utf8")).items).toMatchObject([{ id: item.id, restartHold: true }]);
        }
        if (scenario !== "halted") {
          await session.prompt("independent input");
          await session.waitForIdle();
          expect(faux.getPendingResponseCount()).toBe(0);
          expect(starts).toEqual(wake ? [item.id] : []);
        }
        expect(fs.existsSync(counter) ? fs.readFileSync(counter, "utf8").trim().split("\n").length : 0).toBe(wake ? 1 : 0);
        expect(fs.existsSync(journal)).toBe(!wake && scenario !== "already appended");
      } finally {
        main?.closeFollowUpDrain();
        session.dispose();
      }
    } finally {
      for (const source of [journal, `${journal}.delivered`]) {
        if (fs.existsSync(source)) fs.writeFileSync(path.join(kept, path.basename(source)), fs.readFileSync(source), { flag: "wx" });
      }
    }
  });
});
