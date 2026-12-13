import { mkdtemp } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createAssistantMessageEventStream, type AssistantMessage, type Provider } from "@earendil-works/pi-ai";
import { createAgentSession, DefaultResourceLoader, ModelRuntime, SessionManager, SettingsManager } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";
import { expect, it } from "vitest";
import { registerLazyCompactionHook } from "../src/compaction/lazy-hook.js";
import { createKeptTraceDirectory } from "./helpers/crash-evidence.js";

// #2199: after one tool turn, plain chat must still be compactable. Drive Pi's
// actual cut preparation, extension dispatch, checkpoint replay and next turn.
it.each([
  { engine: "pi", mode: "auto" },
  { engine: "fabric", mode: "auto" },
  { engine: "pi", mode: "manual" },
  { engine: "fabric", mode: "manual" },
  { engine: "fabric", mode: "pi-vcc" },
] as const)("compacts chat after a completed tool call ($engine, $mode)", async ({ engine, mode }) => {
  const contextWindow = mode === "auto" ? 16_000 : 200_000;
  const cwd = await mkdtemp(path.join(os.tmpdir(), "fabric-chat-"));
  const manager = SessionManager.create(cwd, createKeptTraceDirectory(`fabric-chat-${engine}-${mode}`));
  const settingsManager = SettingsManager.inMemory({
    defaultProjectTrust: "never", compaction: { enabled: true, keepRecentTokens: 1000, reserveTokens: 1024 }, retry: { enabled: false },
  });
  const warnings: string[] = [];
  let toolRuns = 0;
  let toolDone = false;
  let answers = 0;
  let overflows = 0;
  const provider: Provider = {
    id: "offline-chat", name: "Offline chat",
    auth: { apiKey: { name: "Offline", check: async () => ({ type: "api_key", source: "fixture" }), resolve: async () => ({ auth: {} }) } },
    getModels: () => [{ id: "fixture", name: "Fixture", provider: "offline-chat", api: "offline-chat", baseUrl: "http://invalid.local", reasoning: false, input: ["text"], cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow, maxTokens: 2048 }],
    stream: (model, context) => provider.streamSimple(model, context),
    streamSimple(model, context) {
      const request = JSON.stringify(context.messages);
      const input = Math.ceil(request.length / 4);
      const message: AssistantMessage = {
        role: "assistant", content: [], api: model.api, provider: model.provider, model: model.id, stopReason: "stop", timestamp: Date.now(),
        usage: { input, output: 5, cacheRead: 0, cacheWrite: 0, totalTokens: input + 5, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
      };
      if (request.includes("context summarization assistant")) {
        message.content = [{ type: "text", text: "## Goal\nRig summary.\n## Progress\nEarlier chat." }];
      } else if (input > contextWindow) {
        overflows++;
        message.stopReason = "error";
        message.errorMessage = `maximum context length is ${contextWindow} tokens; requested ${input} tokens`;
      } else if (!toolRuns) {
        message.stopReason = "toolUse";
        message.content = [{ type: "toolCall", id: "small-call", name: "small_tool", arguments: {} }];
      } else if (!toolDone) {
        toolDone = request.includes("SMALL_TOOL_RESULT");
        message.content = [{ type: "text", text: "Tool turn done." }];
      } else {
        message.content = [{ type: "text", text: `Chat reply ${++answers}` }];
      }
      const stream = createAssistantMessageEventStream();
      stream.push({ type: "start", partial: message });
      if (message.stopReason === "error") stream.push({ type: "error", reason: "error", error: message });
      else stream.push({ type: "done", reason: message.stopReason === "toolUse" ? "toolUse" : "stop", message });
      stream.end();
      return stream;
    },
  };
  const loader = new DefaultResourceLoader({
    cwd, agentDir: cwd, settingsManager, noExtensions: true, noSkills: true, noThemes: true, noPromptTemplates: true,
    agentsFilesOverride: () => ({ agentsFiles: [] }),
    extensionFactories: [pi => {
      pi.registerProvider(provider);
      pi.registerTool({
        name: "small_tool", label: "Small tool", description: "Return a short answer.", parameters: Type.Object({}),
        async execute() { toolRuns++; return { content: [{ type: "text", text: "SMALL_TOOL_RESULT" }], details: {} }; },
      });
      if (mode === "pi-vcc") pi.on("session_before_compact", event => {
        Object.assign(event, { _piVccOverriding: true });
        const { firstKeptEntryId, tokensBefore } = event.preparation;
        return { compaction: { summary: "PI_VCC_SUMMARY", firstKeptEntryId, tokensBefore } };
      });
      registerLazyCompactionHook(pi, { getEngine: () => engine, getTargetContextRatio: () => 0.65 });
    }],
  });
  await loader.reload();
  expect(loader.getExtensions().errors).toEqual([]);
  const modelRuntime = await ModelRuntime.create({ authPath: path.join(cwd, "auth.json"), modelsPath: null, modelsStorePath: path.join(cwd, "models.json"), refreshOnCreate: false });
  const open = (sessionManager: SessionManager) => createAgentSession({ cwd, agentDir: cwd, settingsManager, modelRuntime, resourceLoader: loader, sessionManager });
  const { session } = await open(manager);
  try {
    await session.bindExtensions({ uiContext: {
      ...session.extensionRunner.getUIContext(), notify(text, level) { if (level === "warning") warnings.push(text); },
    } });
    await session.setModel(modelRuntime.getModel("offline-chat", "fixture")!);
    await session.prompt("Run the small tool once.");
    expect({ toolRuns, toolDone }).toEqual({ toolRuns: 1, toolDone: true });
    const checkpoints = () => manager.getBranch().filter(entry => entry.type === "compaction");
    if (mode === "pi-vcc") {
      for (let i = 0; i < 3; i++) await session.prompt("Short follow-up question." + " old".repeat(400));
      await session.compact();
      expect(checkpoints().map(entry => entry.summary)).toEqual(["PI_VCC_SUMMARY"]);
    } else {
      const auto = mode === "auto";
      const turns = auto ? 24 : 9;
      const contextBytes = () => JSON.stringify(manager.buildSessionContext().messages).length;
      for (let i = 1; i <= turns; i++) {
        await session.prompt(`Discussion question ${i}.` + " old".repeat(auto ? 1200 : i === 9 ? 0 : 1500));
        if (!auto && (i === 6 || i === 8)) {
          const before = contextBytes();
          await session.compact();
          expect.soft(contextBytes()).toBeLessThan(before);
          expect.soft(manager.buildSessionContext().messages.some(message => message.role === "toolResult")).toBe(false);
        }
      }
      // Pi can cross the limit on a new question, then compact and retry it once.
      expect({ answers, overflows, checkpoints: checkpoints().length }).toEqual({ answers: turns, overflows: auto ? 2 : 0, checkpoints: 2 });
      expect(session.getLastAssistantText()).toBe(`Chat reply ${turns}`);
    }
    expect(warnings).toEqual([]);
  } finally {
    session.dispose();
  }
  const restored = SessionManager.open(manager.getSessionFile()!);
  expect(restored.buildSessionContext()).toEqual(manager.buildSessionContext());
  const before = answers;
  await loader.reload();
  const { session: reopened } = await open(restored);
  try {
    await reopened.bindExtensions({});
    await reopened.setModel(modelRuntime.getModel("offline-chat", "fixture")!);
    await reopened.prompt("Continue the discussion after reopening.");
    expect(reopened.getLastAssistantText()).toBe(`Chat reply ${before + 1}`);
    expect(toolRuns).toBe(1);
  } finally {
    reopened.dispose();
  }
}, 30_000);
