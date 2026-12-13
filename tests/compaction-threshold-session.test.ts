import { mkdtemp } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai";
import {
  createAgentSession, DefaultResourceLoader, ModelRuntime, SessionManager, SettingsManager,
  type SessionBeforeCompactEvent,
} from "@earendil-works/pi-coding-agent";
import { expect, it } from "vitest";
import { registerLazyCompactionHook } from "../src/compaction/lazy-hook.js";
import { createKeptTraceDirectory } from "./helpers/crash-evidence.js";

// #2206: only the two premature threshold decisions permit a fitting peer
// input to start. A failed summary at the same Pi boundary is a real veto.
it.each([
  { engine: "pi", mode: "tokens" },
  { engine: "pi", mode: "ratio" },
  { engine: "fabric", mode: "tokens" },
  { engine: "fabric", mode: "ratio" },
  { engine: "fabric", mode: "summary-too-large" },
  { engine: "fabric", mode: "reserve-breached" },
] as const)("distinguishes deferral from refusal on Pi's prepared threshold ($engine, $mode)", async ({ engine, mode }) => {
  const cwd = await mkdtemp(path.join(os.tmpdir(), "fabric-threshold-"));
  const manager = SessionManager.create(cwd, createKeptTraceDirectory(`fabric-threshold-${engine}-${mode}`));
  const provider = fauxProvider();
  const model = provider.getModel();
  const modelRuntime = await ModelRuntime.create({ modelsPath: null, refreshOnCreate: false, authPath: path.join(cwd, "auth.json") });
  modelRuntime.registerNativeProvider(provider.provider);
  const events: SessionBeforeCompactEvent[] = [];
  const loader = new DefaultResourceLoader({
    cwd, agentDir: cwd, noExtensions: true, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
    extensionFactories: [pi => {
      pi.on("session_before_compact", event => { events.push(event); });
      registerLazyCompactionHook(pi, {
        getEngine: () => engine,
        getThresholdTokens: () => mode === "ratio" ? undefined : mode === "summary-too-large" ? 1000 : model.contextWindow - 1000,
        getThresholdContextRatio: () => 0.9,
        getTargetContextRatio: () => 0.65,
        getOutputReserveTokens: () => mode === "reserve-breached" ? model.contextWindow - 1000 : 0,
      });
    }],
  });
  await loader.reload();
  expect(loader.getExtensions().errors).toEqual([]);
  const { session } = await createAgentSession({
    cwd, agentDir: cwd, modelRuntime, model, resourceLoader: loader, sessionManager: manager, noTools: "all",
    settingsManager: SettingsManager.inMemory({
      retry: { enabled: false }, compaction: { enabled: true, keepRecentTokens: 1, reserveTokens: model.contextWindow - 1000 },
    }),
  });
  try {
    await session.bindExtensions({});
    let deliveries = 0;
    provider.setResponses([fauxAssistantMessage("first"), fauxAssistantMessage("second"), context => {
      deliveries += JSON.stringify(context.messages).split("PEER_FITS").length - 1;
      return fauxAssistantMessage("handled");
    }]);
    await session.prompt("first question");
    await session.prompt("second question " + "x".repeat(8000));
    expect(events).toHaveLength(1);
    const event = events[0]!;
    expect(event.reason).toBe("threshold");
    expect(event.preparation.tokensBefore).toBeGreaterThan(1000);
    expect(manager.getBranch().some(entry => entry.type === "compaction")).toBe(false);
    // Pi 1.1.0's failure notification hides the marker. Dispatch the same
    // preparation through Pi's public runner to check the exact hook result.
    const result = await session.extensionRunner.emit({ ...event, signal: new AbortController().signal });
    if (mode === "tokens" || mode === "ratio") {
      expect(result).toStrictEqual({ cancel: true, decline: "threshold" });
      await session.sendCustomMessage({ customType: "peer", content: "PEER_FITS", display: true, details: {} },
        { triggerTurn: true, deliverAs: "followUp" });
      await session.waitForIdle();
      expect([provider.state.callCount, deliveries, session.pendingMessageCount]).toEqual([3, 1, 0]);
    } else {
      expect(result).toStrictEqual({ cancel: true });
      expect(provider.state.callCount).toBe(2);
    }
    expect(SessionManager.open(manager.getSessionFile()!).buildSessionContext()).toEqual(manager.buildSessionContext());
  } finally {
    session.dispose();
  }
});
