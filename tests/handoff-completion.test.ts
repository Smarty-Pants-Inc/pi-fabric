import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { describe, expect, it, vi } from "vitest";
import { messageRenderOptions } from "./helpers/message-render-options.js";
import { visibleWidth } from "@earendil-works/pi-tui";
import { HANDOFF_COMPLETION_MESSAGE_TYPE, queueHandoffCompletion } from "../src/agents/handoff-completion.js";
import { registerHandoffCompletionRenderer } from "../src/ui/handoff-completion.js";

describe("handoff completion message", () => {
  const send = (implementation?: unknown) => {
    const sendMessage = vi.fn();
    queueHandoffCompletion({ sendMessage } as unknown as ExtensionAPI,
      { model: "provider/executor" },
      { completed: true, status: "completed", implementation });
    return sendMessage.mock.calls[0]![0];
  };

  it.each([undefined, {}, { id: "" }, { id: 123 }])("capable report with unknown child %j makes no sender claim", agent => {
    const sendMessage = vi.fn();
    queueHandoffCompletion({ sendMessage, hostCapabilities: { turnProvenance: 1 } } as unknown as ExtensionAPI,
      { name: "Paul", model: "provider/executor" }, { completed: false, status: "failed", agent });
    expect(sendMessage).toHaveBeenCalledOnce();
    expect(sendMessage.mock.calls[0]![1]).toEqual({ deliverAs: "followUp", triggerTurn: true });
  });

  it("capable child report without a name never borrows the requested name", () => {
    const sendMessage = vi.fn();
    queueHandoffCompletion({ sendMessage, hostCapabilities: { turnProvenance: 1 } } as unknown as ExtensionAPI,
      { name: "Paul" }, { completed: true, status: "completed", agent: { id: "child" } });
    expect(sendMessage.mock.calls[0]![1]).toEqual({ deliverAs: "followUp", triggerTurn: true,
      provenance: { v: 1, channel: "fabric", sender: { id: "child", kind: "agent", verified: "mesh" }, via: "followUp" },
    });
  });

  it("preserves structured conclusions and handles missing output honestly", () => {
    expect(send({ checks: ["passed"], pr: "https://example.com/pull/42" }).content)
      .toContain('"pr":"https://example.com/pull/42"');
    expect(send().details.displayText).toContain("No conclusion returned");
    expect(send("").details.displayText).toContain("No conclusion returned");
  });

  it("marks interrupted handoff output partial and carries the separate warning", () => {
    const sendMessage = vi.fn();
    const warning = "final report interrupted by a model stream error; showing the last persisted output";
    queueHandoffCompletion({ sendMessage } as unknown as ExtensionAPI, {},
      { completed: false, status: "failed", implementation: "VERDICT: PASS", partialText: "VERDICT: PASS", error: "stream disconnected", warnings: [warning] });
    const message = sendMessage.mock.calls[0]![0];
    expect(message.details).toMatchObject({ status: "failed", completed: false });
    expect(message.content).toContain("Partial output (not a completed report):\nVERDICT: PASS");
    expect(message.content).toContain(`[pi-fabric warning] ${warning}`);
    expect(message.content).toContain("The handoff ended without completing");
  });
  it("bounds large reports without losing the continuation instruction", () => {
    const message = send("start " + "x".repeat(20000) + " end abc123");
    expect(message.content.length).toBeLessThan(10000);
    expect(message.details.displayText).toContain("Report truncated");
    expect(message.details.displayText).toContain("end abc123");
    expect(message.content).toContain("Do not redo the work");
  });

  it("registers a renderer that shows the conclusion but never its internal prompt", () => {
    const registerMessageRenderer = vi.fn<ExtensionAPI["registerMessageRenderer"]>();
    registerHandoffCompletionRenderer({ registerMessageRenderer } as unknown as ExtensionAPI);
    expect(registerMessageRenderer).toHaveBeenCalledTimes(1);
    const [type, render] = registerMessageRenderer.mock.calls[0]!;
    expect(type).toBe(HANDOFF_COMPLETION_MESSAGE_TYPE);
    const message = { ...send("Implemented guard; tests passed; commit abc123"), role: "custom", timestamp: 1 };
    for (const expanded of [false, true]) {
      const component = render(message, messageRenderOptions(expanded), {} as never)!;
      const lines = component.render(40);
      const text = lines.join("\n");
      expect(text).toContain("abc123");
      expect(text).not.toContain("Reply to the user");
      expect(text).not.toContain("Do not redo");
      expect(lines.every(line => visibleWidth(line) <= 40)).toBe(true);
    }
    const restored = render({ ...message, details: undefined }, messageRenderOptions(true, 0), {} as never)!;
    expect(restored.render(80).join("\n")).toContain("See the handoff tool result");
  });
});
