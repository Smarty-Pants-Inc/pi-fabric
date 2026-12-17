import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import type { CapturedToolCatalog } from "../src/capture/catalog.js";
import { registerFabricCommand } from "../src/commands/fabric.js";
import { FABRIC_PREWALK_REQUEST_EVENT } from "../src/protocol.js";
import { PrewalkController } from "../src/prewalk/controller.js";
import {
  PREWALK_ARMED_MESSAGE_TYPE,
  prewalkArmedPrompt,
} from "../src/prewalk/messages.js";
import type { FabricState } from "../src/fabric-state.js";
import type { FabricUiController } from "../src/ui/controller.js";

describe("/fabric command", () => {
  afterEach(() => vi.unstubAllEnvs());

  it.each(["reload", "prewalk --off", "prewalk --cancel"])("keeps unavailable return feedback visible for typed %s in an org pane", async (command) => {
    vi.stubEnv("SMARTY_ROLE", "org-agent@x");
    let handler!: (args: string, context: ExtensionContext) => Promise<void>;
    const pi = { registerCommand: (_name: string, definition: { handler: typeof handler }) => { handler = definition.handler; } } as unknown as ExtensionAPI;
    const prewalk = new PrewalkController();
    prewalk.hydrateBorrowedMain({ returnModel: "anthropic/retired", executorModel: "anthropic/executor" });
    const state = {
      ensure: vi.fn(async () => {}), initialize: vi.fn(async () => {}), kernelReloadRequired: false,
      config: { agents: { enabled: true } }, prewalk, prewalkDrift: { drop: vi.fn() },
    } as unknown as FabricState;
    const notify = vi.fn();
    const context = {
      model: { provider: "anthropic", id: "executor" }, modelRegistry: { find: () => undefined },
      sessionManager: { getSessionId: () => "session-1", getBranch: () => [] },
      ui: { notify, setStatus: vi.fn() },
    } as unknown as ExtensionContext;
    registerFabricCommand(pi, {
      state, fabricUi: { stop: vi.fn() } as unknown as FabricUiController,
      capturedTools: {} as CapturedToolCatalog, applyFabricMode: vi.fn(), suspendToolCapture: vi.fn(),
    });

    await handler(command, context);

    expect(notify).toHaveBeenCalledWith(
      "Prewalk left Main on the executor; could not restore unavailable model anthropic/retired.", "error",
    );
    expect(notify).toHaveBeenCalledWith(command === "reload" ? "Pi Fabric reloaded" : "Fabric prewalk cancelled", "info");
  });

  it("appends observation-degraded labels to status and adds nothing when health recovers", async () => {
    let handler!: (args: string, context: ExtensionContext) => Promise<void>;
    const pi = { registerCommand: (_name: string, command: { handler: typeof handler }) => { handler = command.handler; } } as unknown as ExtensionAPI;
    let health: string[] = [];
    const state = {
      ensure: vi.fn(async () => {}), cwd: "project", config: DEFAULT_FABRIC_CONFIG,
      registry: { providers: () => [] }, actors: { list: () => [] }, mesh: { root: "mesh" },
      prewalk: { status: () => ({ state: "idle" }) }, foregroundTools: () => [],
      observationHealth: () => health,
    } as unknown as FabricState;
    const notify = vi.fn();
    const context = { ui: { notify } } as unknown as ExtensionContext;
    registerFabricCommand(pi, { state, fabricUi: {} as FabricUiController, capturedTools: { size: 0 } as CapturedToolCatalog,
      applyFabricMode: vi.fn(), suspendToolCapture: vi.fn() });
    await handler("status", context);
    const healthy = notify.mock.lastCall![0];
    expect(healthy).not.toContain("observation-");
    health = ["observation-degraded:configuration", "observation-degraded:lifecycle", "observation-degraded:control-plane", "observation-degraded:residency"];
    await handler("status", context);
    expect(notify).toHaveBeenLastCalledWith(healthy + "\n" + health.join("\n"), "info");
    health = [];
    await handler("status", context);
    expect(notify).toHaveBeenLastCalledWith(healthy, "info");
  });
  it("preserves thrown activation errors rather than reporting them as import failures", async () => {
    let handler!: (args: string, context: ExtensionContext) => Promise<void>;
    const pi = { registerCommand: (_name: string, command: { handler: typeof handler }) => { handler = command.handler; } } as unknown as ExtensionAPI;
    const failure = new Error("activation failed");
    const state = { ensure: vi.fn().mockRejectedValue(failure) } as unknown as FabricState;
    const notify = vi.fn();
    registerFabricCommand(pi, {
      state, fabricUi: {} as FabricUiController, capturedTools: {} as CapturedToolCatalog,
      applyFabricMode: vi.fn(), suspendToolCapture: vi.fn(),
    });
    await expect(handler("status", { ui: { notify } } as unknown as ExtensionContext)).rejects.toBe(failure);
    expect(notify).not.toHaveBeenCalled();
  });

  it("opens the dashboard when invoked without arguments", async () => {
    let handler: ((argumentsText: string, context: ExtensionContext) => Promise<void>) | undefined;
    const pi = {
      registerCommand: vi.fn(
        (
          _name: string,
          definition: {
            handler: (argumentsText: string, context: ExtensionContext) => Promise<void>;
          },
        ) => {
          handler = definition.handler;
        },
      ),
    } as unknown as ExtensionAPI;
    const state = {
      ensure: vi.fn().mockResolvedValue(undefined),
    } as unknown as FabricState;
    const fabricUi = {
      openDashboard: vi.fn().mockResolvedValue(undefined),
    } as unknown as FabricUiController;
    const context = {} as ExtensionContext;

    registerFabricCommand(pi, {
      state,
      fabricUi,
      capturedTools: {} as CapturedToolCatalog,
      applyFabricMode: vi.fn(),
      suspendToolCapture: vi.fn(),
      autoArmPrewalk: vi.fn(async () => {}),
    });
    expect(handler).toBeDefined();

    await handler!("", context);

    expect(state.ensure).toHaveBeenCalledWith(context);
    expect(fabricUi.openDashboard).toHaveBeenCalledWith(context);
  });

  it("keeps the /fabric ui dashboard alias", async () => {
    let handler: ((argumentsText: string, context: ExtensionContext) => Promise<void>) | undefined;
    const pi = {
      registerCommand: vi.fn((_name: string, definition: { handler: typeof handler }) => {
        handler = definition.handler;
      }),
    } as unknown as ExtensionAPI;
    const state = { ensure: vi.fn().mockResolvedValue(undefined) } as unknown as FabricState;
    const fabricUi = { openDashboard: vi.fn().mockResolvedValue(undefined) } as unknown as FabricUiController;
    const context = {} as ExtensionContext;

    registerFabricCommand(pi, {
      state,
      fabricUi,
      capturedTools: {} as CapturedToolCatalog,
      applyFabricMode: vi.fn(),
      suspendToolCapture: vi.fn(),
      autoArmPrewalk: vi.fn(async () => {}),
    });
    await handler!("ui", context);

    expect(fabricUi.openDashboard).toHaveBeenCalledWith(context);
  });

  it("escalates a pending kernel switch to Pi reload and returns from the old context", async () => {
    let handler: any;
    const pi = { registerCommand: (_name: string, definition: any) => { handler = definition.handler; } } as unknown as ExtensionAPI;
    const state = { ensure: vi.fn(async () => {}), initialize: vi.fn(async () => {}), kernelReloadRequired: true } as unknown as FabricState;
    const reload = vi.fn(async () => {});
    const notify = vi.fn();
    const refreshToolDisplay = vi.fn();
    registerFabricCommand(pi, { state, fabricUi: { stop: vi.fn() } as unknown as FabricUiController, capturedTools: {} as CapturedToolCatalog, applyFabricMode: vi.fn(), suspendToolCapture: vi.fn(), refreshToolDisplay });
    await handler("reload", { reload, ui: { notify } });
    expect(reload).toHaveBeenCalledOnce();
    expect(notify).not.toHaveBeenCalled();
    expect(refreshToolDisplay).not.toHaveBeenCalled();
  });

  it("lets the activation hook own reload setup and keeps failure suspended", async () => {
    let handler: ((argumentsText: string, context: ExtensionContext) => Promise<void>) | undefined;
    const pi = {
      registerCommand: vi.fn((_name, command) => { handler = command.handler; }),
    } as unknown as ExtensionAPI;
    const state = {
      ensure: vi.fn().mockResolvedValue(undefined),
      initialize: vi.fn().mockRejectedValue(new Error("reload failed")),
    } as unknown as FabricState;
    const fabricUi = { stop: vi.fn(), start: vi.fn() } as unknown as FabricUiController;
    const applyFabricMode = vi.fn();
    const suspendToolCapture = vi.fn();
    const autoArmPrewalk = vi.fn(async () => {});
    const context = {} as ExtensionContext;

    registerFabricCommand(pi, {
      state,
      fabricUi,
      capturedTools: {} as CapturedToolCatalog,
      applyFabricMode,
      suspendToolCapture,
      autoArmPrewalk,
    });

    await expect(handler!("reload", context)).rejects.toThrow("reload failed");
    expect(fabricUi.stop).toHaveBeenCalledTimes(2);
    expect(suspendToolCapture).toHaveBeenCalledTimes(2);
    expect(applyFabricMode).not.toHaveBeenCalled();
    expect(fabricUi.start).not.toHaveBeenCalled();
    expect(autoArmPrewalk).not.toHaveBeenCalled();
  });

  it("re-renders existing cards after a successful reload so external edits apply", async () => {
    let handler: ((argumentsText: string, context: ExtensionContext) => Promise<void>) | undefined;
    const pi = {
      registerCommand: vi.fn((_name, command) => { handler = command.handler; }),
    } as unknown as ExtensionAPI;
    const state = {
      ensure: vi.fn().mockResolvedValue(undefined),
      initialize: vi.fn().mockResolvedValue(undefined),
    } as unknown as FabricState;
    const fabricUi = { stop: vi.fn(), start: vi.fn() } as unknown as FabricUiController;
    const refreshToolDisplay = vi.fn();
    const notify = vi.fn();
    const context = {
      ui: { notify },
    } as unknown as ExtensionContext;

    registerFabricCommand(pi, {
      state,
      fabricUi,
      capturedTools: {} as CapturedToolCatalog,
      applyFabricMode: vi.fn(),
      suspendToolCapture: vi.fn(),
      refreshToolDisplay,
    });

    await handler!("reload", context);
    expect(state.initialize).toHaveBeenCalledWith(context);
    expect(notify).toHaveBeenCalledWith("Pi Fabric reloaded", "info");
    expect(refreshToolDisplay).toHaveBeenCalledOnce();
  });

  it("arms prewalk with the configured executor and submits an inline task", async () => {
    let handler: ((argumentsText: string, context: ExtensionContext) => Promise<void>) | undefined;
    const sendUserMessage = vi.fn();
    const sendMessage = vi.fn();
    const pi = {
      sendUserMessage,
      sendMessage,
      registerCommand: vi.fn((_name: string, definition: { handler: typeof handler }) => {
        handler = definition.handler;
      }),
    } as unknown as ExtensionAPI;
    const arm = vi.fn();
    const state = {
      ensure: vi.fn().mockResolvedValue(undefined),
      config: {
        fullCodeMode: true,
        schema: { mode: "off" },
        prewalk: { mode: "in-place", model: "anthropic/executor" },
        agents: { enabled: true },
      },
      prewalk: { arm, status: vi.fn(), cancel: vi.fn() },
    } as unknown as FabricState;
    const context = {
      sessionManager: { getSessionId: () => "session-1", getBranch: () => [] },
      ui: { setStatus: vi.fn(), notify: vi.fn() },
    } as unknown as ExtensionContext;

    registerFabricCommand(pi, {
      state,
      fabricUi: {} as FabricUiController,
      capturedTools: {} as CapturedToolCatalog,
      applyFabricMode: vi.fn(),
      suspendToolCapture: vi.fn(),
      autoArmPrewalk: vi.fn(async () => {}),
    });
    await handler!("prewalk Implement the token guard", context);

    expect(arm).toHaveBeenCalledWith({
      model: "anthropic/executor",
      mode: "in-place",
      sessionId: "session-1",
      task: "Implement the token guard",
    });
    expect(sendUserMessage).toHaveBeenCalledWith("Implement the token guard", { deliverAs: "followUp" });
    expect(sendMessage).toHaveBeenCalledWith(
      {
        customType: PREWALK_ARMED_MESSAGE_TYPE,
        content: prewalkArmedPrompt("in-place", "anthropic/executor"),
        display: false,
        details: { mode: "in-place", model: "anthropic/executor" },
      },
      { deliverAs: "nextTurn" },
    );
    // Advisory framing lands in the queue before the task submission.
    expect(sendMessage.mock.invocationCallOrder[0]).toBeLessThan(
      sendUserMessage.mock.invocationCallOrder[0]!,
    );
  });

  // Shared harness for the interactive prewalk executor-model tests: one
  // /fabric registration with mockable picker surfaces.
  const registerPrewalkPicker = async ({
    custom,
    hasUI = true,
    models = [
      { provider: "openai", id: "executor" },
      { provider: "anthropic", id: "other" },
    ],
    prewalkModel,
    selectResult,
  }: {
    custom?: unknown;
    hasUI?: boolean;
    models?: Array<{ provider: string; id: string }>;
    prewalkModel?: string;
    selectResult?: string;
  }) => {
    let handler: ((argumentsText: string, context: ExtensionContext) => Promise<void>) | undefined;
    const sendMessage = vi.fn();
    const sendUserMessage = vi.fn();
    const pi = {
      sendUserMessage,
      sendMessage,
      registerCommand: vi.fn((_name: string, definition: { handler: typeof handler }) => {
        handler = definition.handler;
      }),
    } as unknown as ExtensionAPI;
    vi.stubEnv("PI_CODING_AGENT_DIR", await mkdtemp(path.join(os.tmpdir(), "fabric-command-prewalk-")));
    const arm = vi.fn();
    const select = vi.fn().mockResolvedValue(selectResult);
    const notify = vi.fn();
    const state = {
      ensure: vi.fn().mockResolvedValue(undefined),
      config: {
        fullCodeMode: true,
        schema: { mode: "off" },
        prewalk: { mode: "in-place", model: prewalkModel },
        agents: { enabled: true },
      },
      prewalk: { arm, status: vi.fn(), cancel: vi.fn() },
    } as unknown as FabricState;
    const context = {
      hasUI,
      modelRegistry: {
        getAvailable: () => models,
        find: (provider: string, id: string) => models.find(model => model.provider === provider && model.id === id),
      },
      sessionManager: { getSessionId: () => "session-1", getBranch: () => [] },
      ui: { select, custom, setStatus: vi.fn(), notify },
    } as unknown as ExtensionContext;

    registerFabricCommand(pi, {
      state,
      fabricUi: {} as FabricUiController,
      capturedTools: {} as CapturedToolCatalog,
      applyFabricMode: vi.fn(),
      suspendToolCapture: vi.fn(),
      autoArmPrewalk: vi.fn(async () => {}),
    });
    return { handler: handler!, context, arm, select, custom, sendMessage, sendUserMessage, notify };
  };

  // Drives a FabricModelSelector custom dialog with a single keypress.
  const customPickerDriver = (input: string) =>
    vi.fn(
      (
        factory: (
          tui: unknown,
          theme: unknown,
          keybindings: unknown,
          done: (result: unknown) => void,
        ) => { handleInput: (data: string) => void },
      ) =>
        new Promise((resolve) => {
          const theme = {
            fg: (_color: string, text: string) => text,
            bg: (_color: string, text: string) => text,
            bold: (text: string) => text,
          };
          factory(undefined, theme, undefined, (result) => resolve(result)).handleInput(input);
        }),
    );

  it("falls back to the plain model picker when custom dialogs are unavailable", async () => {
    const { handler, context, arm, select, sendMessage } = await registerPrewalkPicker({
      selectResult: "openai/executor",
    });
    await handler("prewalk", context);

    expect(select).toHaveBeenCalledWith("Prewalk executor model", [
      "anthropic/other",
      "openai/executor",
    ]);
    expect(arm).toHaveBeenCalledWith({
      model: "openai/executor",
      mode: "in-place",
      sessionId: "session-1",
    });
    expect(sendMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        customType: PREWALK_ARMED_MESSAGE_TYPE,
        content: prewalkArmedPrompt("in-place", "openai/executor"),
        display: false,
      }),
      { deliverAs: "nextTurn" },
    );
    vi.unstubAllEnvs();
  });

  it("opens the searchable FabricModelSelector when custom dialogs are available", async () => {
    const { handler, context, arm, select, sendMessage, custom } = await registerPrewalkPicker({
      custom: customPickerDriver("\r"),
    });
    await handler("prewalk", context);

    expect(custom).toHaveBeenCalledTimes(1);
    expect(select).not.toHaveBeenCalled();
    expect(arm).toHaveBeenCalledWith({
      model: "anthropic/other",
      mode: "in-place",
      sessionId: "session-1",
    });
    expect(sendMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        customType: PREWALK_ARMED_MESSAGE_TYPE,
        content: prewalkArmedPrompt("in-place", "anthropic/other"),
        display: false,
      }),
      { deliverAs: "nextTurn" },
    );
    vi.unstubAllEnvs();
  });

  it("arms nothing when the rich picker is cancelled", async () => {
    const { handler, context, arm, select, sendMessage, sendUserMessage } =
      await registerPrewalkPicker({ custom: customPickerDriver("\x1b") });
    await handler("prewalk", context);

    expect(arm).not.toHaveBeenCalled();
    expect(sendMessage).not.toHaveBeenCalled();
    expect(sendUserMessage).not.toHaveBeenCalled();
    expect(select).not.toHaveBeenCalled();
    vi.unstubAllEnvs();
  });

  it("falls back to the plain picker when the custom dialog throws", async () => {
    const { handler, context, arm, select, sendMessage } = await registerPrewalkPicker({
      custom: vi.fn(() => Promise.reject(new Error("custom dialog failed"))),
    });
    await handler("prewalk", context);

    expect(select).toHaveBeenCalledWith("Prewalk executor model", [
      "anthropic/other",
      "openai/executor",
    ]);
    expect(arm).not.toHaveBeenCalled();
    expect(sendMessage).not.toHaveBeenCalled();
    vi.unstubAllEnvs();
  });

  it("notifies instead of prompting when no models are available", async () => {
    const { handler, context, arm, select, notify } = await registerPrewalkPicker({ models: [] });
    await handler("prewalk", context);

    expect(notify).toHaveBeenCalledWith(
      "Prewalk needs an explicit Pi executor model. Configure prewalk.model in /fabric settings.",
      "error",
    );
    expect(select).not.toHaveBeenCalled();
    expect(arm).not.toHaveBeenCalled();
    vi.unstubAllEnvs();
  });

  it("notifies instead of prompting when the host has no UI", async () => {
    const { handler, context, arm, select, notify } = await registerPrewalkPicker({ hasUI: false });
    await handler("prewalk", context);

    expect(notify).toHaveBeenCalledWith(
      "Prewalk needs prewalk.model in non-interactive mode.",
      "error",
    );
    expect(select).not.toHaveBeenCalled();
    expect(arm).not.toHaveBeenCalled();
    vi.unstubAllEnvs();
  });

  it("rejects a configured model without provider/model form", async () => {
    const { handler, context, arm, select, notify } = await registerPrewalkPicker({
      prewalkModel: "executor-model",
    });
    await handler("prewalk", context);

    expect(notify).toHaveBeenCalledWith("prewalk.model must use provider/model form.", "error");
    expect(select).not.toHaveBeenCalled();
    expect(arm).not.toHaveBeenCalled();
    vi.unstubAllEnvs();
  });

  it("acknowledges queued prewalk requests after the arm completes", async () => {
    let requestHandler: ((value: unknown) => void) | undefined;
    let shutdownHandler: (() => void) | undefined;
    const unsubscribe = vi.fn();
    const respond = vi.fn();
    const sendMessage = vi.fn();
    const pi = {
      events: {
        on: vi.fn((channel: string, handler: (value: unknown) => void) => {
          if (channel === FABRIC_PREWALK_REQUEST_EVENT) requestHandler = handler;
          return unsubscribe;
        }),
      },
      on: vi.fn((name: string, handler: () => void) => {
        if (name === "session_shutdown") shutdownHandler = handler;
      }),
      registerCommand: vi.fn(),
      sendMessage,
      sendUserMessage: vi.fn(),
    } as unknown as ExtensionAPI;
    const arm = vi.fn();
    const state = {
      ensure: vi.fn().mockResolvedValue(undefined),
      config: {
        fullCodeMode: true,
        schema: { mode: "off" },
        prewalk: { mode: "in-place", model: "anthropic/executor", alwaysRearm: false },
        agents: { enabled: true },
      },
      prewalk: { arm, status: vi.fn(), cancel: vi.fn() },
    } as unknown as FabricState;
    const context = {
      sessionManager: { getSessionId: () => "session-1", getBranch: () => [] },
      ui: { setStatus: vi.fn(), notify: vi.fn() },
    } as unknown as ExtensionContext;

    registerFabricCommand(pi, {
      state,
      fabricUi: {} as FabricUiController,
      capturedTools: {} as CapturedToolCatalog,
      applyFabricMode: vi.fn(),
      suspendToolCapture: vi.fn(),
    });

    const claim = vi.fn(() => true);
    requestHandler?.({ version: 1, context, claim, respond });
    await vi.waitFor(() => expect(respond).toHaveBeenCalledWith({ ok: true }));

    expect(claim).toHaveBeenCalledOnce();
    expect(state.ensure).toHaveBeenCalledWith(context);
    expect(arm).toHaveBeenCalledWith({
      model: "anthropic/executor",
      mode: "in-place",
      sessionId: "session-1",
      alwaysRearm: false,
    });
    expect(sendMessage).toHaveBeenCalled();
    shutdownHandler?.();
    // The mock keeps only the last session_shutdown handler: the peer
    // protocol block that unsubscribes the cards and await listeners.
    expect(unsubscribe).toHaveBeenCalledTimes(2);
  });

  it("skips the armed prompt when the identical one already persists", async () => {
    let handler: ((argumentsText: string, context: ExtensionContext) => Promise<void>) | undefined;
    const sendMessage = vi.fn();
    const pi = {
      sendUserMessage: vi.fn(),
      sendMessage,
      registerCommand: vi.fn((_name: string, definition: { handler: typeof handler }) => {
        handler = definition.handler;
      }),
    } as unknown as ExtensionAPI;
    const arm = vi.fn();
    const state = {
      ensure: vi.fn().mockResolvedValue(undefined),
      config: {
        fullCodeMode: true,
        schema: { mode: "off" },
        prewalk: { mode: "trajectory", model: "anthropic/executor" },
        agents: { enabled: true },
      },
      prewalk: { arm, status: vi.fn(), cancel: vi.fn() },
    } as unknown as FabricState;
    const context = {
      sessionManager: {
        getSessionId: () => "session-1",
        getBranch: () => [
          {
            type: "custom_message",
            customType: PREWALK_ARMED_MESSAGE_TYPE,
            content: prewalkArmedPrompt("trajectory", "anthropic/executor"),
          },
        ],
      },
      ui: { setStatus: vi.fn(), notify: vi.fn() },
    } as unknown as ExtensionContext;

    registerFabricCommand(pi, {
      state,
      fabricUi: {} as FabricUiController,
      capturedTools: {} as CapturedToolCatalog,
      applyFabricMode: vi.fn(),
      suspendToolCapture: vi.fn(),
      autoArmPrewalk: vi.fn(async () => {}),
    });
    await handler!("prewalk", context);

    expect(arm).toHaveBeenCalled();
    expect(sendMessage).not.toHaveBeenCalled();
  });

  it("registers no dedicated display subcommand or completion", async () => {
    let handler: ((argumentsText: string, context: ExtensionContext) => Promise<void>) | undefined;
    let completions: ((prefix: string) => Array<{ value: string }> | null) | undefined;
    const pi = {
      registerCommand: vi.fn((_name: string, definition: {
        handler: typeof handler;
        getArgumentCompletions: typeof completions;
      }) => {
        handler = definition.handler;
        completions = definition.getArgumentCompletions;
      }),
    } as unknown as ExtensionAPI;
    const state = {
      initialized: true,
      ensure: vi.fn().mockResolvedValue(undefined),
      config: { ui: { toolDisplay: "full" } },
      reloadConfig: vi.fn(),
    } as unknown as FabricState;
    const refreshToolDisplay = vi.fn();
    const notify = vi.fn();
    const context = {
      cwd: process.cwd(),
      isProjectTrusted: () => true,
      ui: { notify },
    } as unknown as ExtensionContext;

    registerFabricCommand(pi, {
      state,
      fabricUi: {} as FabricUiController,
      capturedTools: {} as CapturedToolCatalog,
      applyFabricMode: vi.fn(),
      suspendToolCapture: vi.fn(),
      autoArmPrewalk: vi.fn(async () => {}),
      refreshToolDisplay,
    });

    expect(completions!("dis")).toBeNull();
    await handler!("display compact", context);
    expect(notify).toHaveBeenCalledWith(
      expect.stringContaining("Usage: /fabric"),
      "warning",
    );
    expect(state.reloadConfig).not.toHaveBeenCalled();
    expect(refreshToolDisplay).not.toHaveBeenCalled();
  });

  it("persists --disable to project config, cancels the arm, and reloads", async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "fabric-command-prewalk-"));
    try {
      let handler: ((argumentsText: string, context: ExtensionContext) => Promise<void>) | undefined;
      const pi = {
        registerCommand: vi.fn((_name: string, definition: { handler: typeof handler }) => {
          handler = definition.handler;
        }),
      } as unknown as ExtensionAPI;
      const cancel = vi.fn();
      const drop = vi.fn();
      const reloadConfig = vi.fn();
      const notify = vi.fn();
      const setStatus = vi.fn();
      const state = {
        ensure: vi.fn().mockResolvedValue(undefined),
        config: {
          fullCodeMode: true,
          schema: { mode: "off" },
          prewalk: { mode: "in-place", model: "anthropic/executor" },
          agents: { enabled: true },
        },
        prewalk: { cancel, status: vi.fn(), arm: vi.fn() },
        prewalkDrift: { drop },
        reloadConfig,
      } as unknown as FabricState;
      const context = {
        cwd: root,
        isProjectTrusted: () => true,
        sessionManager: { getSessionId: () => "session-1" },
        ui: { notify, setStatus },
      } as unknown as ExtensionContext;

      registerFabricCommand(pi, {
        state,
        fabricUi: {} as FabricUiController,
        capturedTools: {} as CapturedToolCatalog,
        applyFabricMode: vi.fn(),
        suspendToolCapture: vi.fn(),
        autoArmPrewalk: vi.fn(async () => {}),
      });
      await handler!("prewalk --disable", context);

      const saved = JSON.parse(
        await readFile(path.join(root, ".pi", "fabric.json"), "utf8"),
      ) as { prewalk?: { enabled?: boolean } };
      expect(saved.prewalk?.enabled).toBe(false);
      expect(reloadConfig).toHaveBeenCalledWith(context);
      expect(cancel).toHaveBeenCalled();
      expect(drop).toHaveBeenCalledWith("session-1");
      expect(setStatus).toHaveBeenCalledWith("fabric-prewalk", undefined);
      expect(notify).toHaveBeenCalledWith(
        expect.stringContaining("Fabric prewalk disabled"),
        "info",
      );

      // --enable flips the flag back without touching the live controller.
      await handler!("prewalk --enable", context);
      const enabled = JSON.parse(
        await readFile(path.join(root, ".pi", "fabric.json"), "utf8"),
      ) as { prewalk?: { enabled?: boolean } };
      expect(enabled.prewalk?.enabled).toBe(true);
      expect(notify).toHaveBeenCalledWith(
        expect.stringContaining("Fabric prewalk enabled"),
        "info",
      );
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it("rejects arming while the prewalk master switch is disabled", async () => {
    let handler: ((argumentsText: string, context: ExtensionContext) => Promise<void>) | undefined;
    const sendUserMessage = vi.fn();
    const pi = {
      sendUserMessage,
      registerCommand: vi.fn((_name: string, definition: { handler: typeof handler }) => {
        handler = definition.handler;
      }),
    } as unknown as ExtensionAPI;
    const arm = vi.fn();
    const notify = vi.fn();
    const state = {
      ensure: vi.fn().mockResolvedValue(undefined),
      config: {
        fullCodeMode: true,
        schema: { mode: "off" },
        prewalk: { enabled: false, mode: "in-place", model: "anthropic/executor" },
        agents: { enabled: true },
      },
      prewalk: { arm, status: vi.fn(), cancel: vi.fn() },
    } as unknown as FabricState;
    const context = {
      sessionManager: { getSessionId: () => "session-1" },
      ui: { notify },
    } as unknown as ExtensionContext;

    registerFabricCommand(pi, {
      state,
      fabricUi: {} as FabricUiController,
      capturedTools: {} as CapturedToolCatalog,
      applyFabricMode: vi.fn(),
      suspendToolCapture: vi.fn(),
      autoArmPrewalk: vi.fn(async () => {}),
    });
    await handler!("prewalk Implement the token guard", context);

    expect(arm).not.toHaveBeenCalled();
    expect(sendUserMessage).not.toHaveBeenCalled();
    expect(notify).toHaveBeenCalledWith(expect.stringContaining("prewalk is disabled"), "error");
  });

});
