import { createAssistantMessageEventStream, type AssistantMessage } from "@earendil-works/pi-ai";
import { SessionManager, type ExtensionAPI, type ExtensionContext, type SessionBeforeCompactEvent } from "@earendil-works/pi-coding-agent";
import { describe, expect, it, vi } from "vitest";
import { handleKeptTailBeforeCompact, KEPT_TAIL_TOOL_RESULT_MAX_BYTES, rawContextTokens, registerCompactionHook } from "../src/compaction/hook.js";
import { registerLazyCompactionHook } from "../src/compaction/lazy-hook.js";

// Keep reason: data safety and the recorded kept-tail overflow failure. Exercise
// the real native compact() and its prompts, not a replacement summary function.
const usage = { input: 10, output: 5, cacheRead: 0, cacheWrite: 0, totalTokens: 15, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } };
const assistant = (content: AssistantMessage["content"]): AssistantMessage => ({
  role: "assistant", content, api: "offline-kept-tail", provider: "offline-kept-tail", model: "fixture", stopReason: "stop", timestamp: 1, usage,
});
const text = (value: string) => [{ type: "text" as const, text: value }];
const bytes = (content: unknown) => Buffer.byteLength(JSON.stringify(content), "utf8");
const exactContent = (size: number) => text("x".repeat(size - bytes(text(""))));
const toolCall = (id: string, name = "read", path = `${id}.ts`) => ({ type: "toolCall" as const, id, name, arguments: { path } });
const user = (manager: SessionManager, content: string) => manager.appendMessage({ role: "user", content, timestamp: 1 });
const reply = (manager: SessionManager, toolCallId: string, content: ReturnType<typeof text>, extra = {}) => manager.appendMessage({
  role: "toolResult", toolCallId, toolName: "read", content, isError: false, timestamp: 2, ...extra,
});
const fixture = () => {
  const manager = SessionManager.inMemory();
  user(manager, "Ordinary earlier task: preserve the existing implementation.");
  const first = manager.appendMessage(assistant([toolCall("a")]));
  return { manager, first };
};
const eventFor = (manager: SessionManager, first: string): SessionBeforeCompactEvent => {
  const projected = manager.buildSessionProjection().entries;
  const index = projected.findIndex(entry => entry.sourceEntry.id === first);
  return {
    type: "session_before_compact", branchEntries: manager.getBranch(), reason: "manual", willRetry: false, signal: new AbortController().signal,
    preparation: {
      firstKeptEntryId: first, messagesToSummarize: projected.slice(0, index).flatMap(entry => entry.messages), turnPrefixMessages: [],
      isSplitTurn: false, previousSummary: "Previous native checkpoint and pending constraints.", tokensBefore: rawContextTokens(manager.getBranch()),
      fileOps: { read: new Set(["earlier.ts"]), written: new Set(), edited: new Set(["changed.ts"]) },
      settings: { enabled: true, reserveTokens: 1024, keepRecentTokens: 1000 },
    },
    customInstructions: "Preserve ordinary work and unresolved requirements.",
  };
};
const harness = (manager: SessionManager) => {
  const requests: { messages: unknown; options: unknown; model: unknown }[] = [];
  const auth = vi.fn(async () => ({ ok: true, apiKey: "session-key", headers: { "x-session": "yes", "x-remove": null }, baseUrl: "http://session.invalid", env: { SESSION_FIXTURE: "1" } }));
  // For a concrete model, ModelRuntime passes provider-neutral reasoning
  // through to the provider's simple stream.
  const streamSimple = vi.fn<ExtensionContext["modelRegistry"]["streamSimple"]>((model, context, options) => {
    requests.push({ messages: context.messages, options, model });
    const response = assistant(text("Ordinary native task summary; keep working on the implementation."));
    const result = createAssistantMessageEventStream();
    result.push({ type: "done", reason: "stop", message: response });
    result.end();
    return result;
  });
  const notify = vi.fn();
  const context = {
    sessionManager: manager, model: { id: "fixture", provider: "offline-kept-tail", api: "offline-kept-tail", baseUrl: "http://original.invalid", reasoning: true, maxTokens: 2048, contextWindow: 128_000 },
    modelRegistry: { getApiKeyAndHeaders: auth, streamSimple }, hasUI: false, ui: { notify }, thinkingLevel: "high",
  } as unknown as ExtensionContext;
  const appendEntry = vi.fn((customType: string, data?: unknown) => { manager.appendCustomEntry(customType, data); });
  const pi = { appendEntry } as unknown as ExtensionAPI;
  return { context, pi, requests, auth, streamSimple, notify, appendEntry };
};
const notice = (size: number, id: string) => `[tool reply of ${size} bytes from read omitted; raw entry ${id} kept in the session file]`;

describe("oversized projected kept-tail guard", () => {
  it.each([KEPT_TAIL_TOOL_RESULT_MAX_BYTES - 1, KEPT_TAIL_TOOL_RESULT_MAX_BYTES])("returns nothing at %i serialized content bytes, without native summary work", size => {
    const { manager, first } = fixture();
    reply(manager, "a", exactContent(size), { details: { deliberatelyNotModelContent: "z".repeat(80_000) } });
    const h = harness(manager);
    expect(bytes(exactContent(size))).toBe(size);
    expect(handleKeptTailBeforeCompact(eventFor(manager, first), h.context, h.pi)).toBeUndefined();
    expect(h.auth).not.toHaveBeenCalled();
    expect(h.streamSimple).not.toHaveBeenCalled();
    expect(h.appendEntry).not.toHaveBeenCalled();
  });

  it.each(["x".repeat(51_174), "\"\\\n".repeat(10_000), "界😀".repeat(10_000)])("measures projected JSON escaping/UTF-8, advances the cut, and preserves native context (%#)", value => {
    const { manager, first } = fixture();
    const content = text(value);
    expect(bytes(content)).toBeGreaterThan(KEPT_TAIL_TOOL_RESULT_MAX_BYTES);
    const giant = reply(manager, "a", content, { details: { rawOnly: "RAW_METADATA".repeat(100_000) } });
    const next = manager.appendMessage(assistant([toolCall("latest")]));
    reply(manager, "latest", text("Latest result"));
    user(manager, "Later work must remain verbatim.");
    const h = harness(manager);
    const event = eventFor(manager, first);
    event.preparation.turnPrefixMessages = [{ role: "user", content: "Existing native turn prefix.", timestamp: 0 }];
    event.preparation.isSplitTurn = true;
    const beforeRaw = JSON.stringify(manager.getEntries());
    const beforePreparation = JSON.stringify(event.preparation, (_key, value) => value instanceof Set ? [...value] : value);
    return Promise.resolve(handleKeptTailBeforeCompact(event, h.context, h.pi)).then(result => {
      expect(result?.compaction).toMatchObject({ firstKeptEntryId: next, tokensBefore: event.preparation.tokensBefore, usage });
      expect(result?.compaction?.summary).toContain("Ordinary native task summary");
      expect(result?.compaction?.summary).toContain(notice(bytes(content), giant));
      expect(result?.compaction?.details).toEqual({ readFiles: ["a.ts", "earlier.ts"], modifiedFiles: ["changed.ts"] });
      expect(h.requests).toHaveLength(1);
      const prompt = JSON.stringify(h.requests[0]!.messages);
      expect(prompt).toContain(notice(bytes(content), giant));
      expect(prompt).toContain("Ordinary earlier task");
      expect(prompt).toContain("Existing native turn prefix");
      expect(prompt).toContain("Previous native checkpoint");
      expect(prompt).toContain(event.customInstructions);
      expect(prompt).not.toContain("Later work must remain verbatim");
      expect(prompt).not.toContain("RAW_METADATA");
      expect(Buffer.byteLength(prompt, "utf8")).toBeLessThan(16_000);
      expect(h.requests[0]!.options).toMatchObject({ apiKey: "session-key", headers: { "x-session": "yes", "x-remove": null }, env: { SESSION_FIXTURE: "1" }, signal: event.signal, cacheRetention: "none", reasoning: "high" });
      expect(h.requests[0]!.model).toMatchObject({ baseUrl: "http://session.invalid" });
      expect(JSON.stringify(manager.getEntries())).toBe(beforeRaw);
      expect(JSON.stringify(event.preparation, (_key, value) => value instanceof Set ? [...value] : value)).toBe(beforePreparation);
    });
  });

  it.each(["stub", "omit"] as const)("ignores a raw giant whose active context edit is %s", mode => {
    const { manager, first } = fixture();
    const giant = reply(manager, "a", text("raw giant ".repeat(300_000)));
    manager.appendContextEdit(giant, mode === "stub" ? { content: text("Already guarded by the existing context edit.") } : null);
    const h = harness(manager);
    expect(handleKeptTailBeforeCompact(eventFor(manager, first), h.context, h.pi)).toBeUndefined();
    expect(h.streamSimple).not.toHaveBeenCalled();
    expect(JSON.stringify(manager.getEntry(giant))).toContain("raw giant ");
  });

  it("closes backwards over overlapping parallel groups without reviving an omitted attempt", async () => {
    const { manager, first } = fixture();
    // Replace the first fixture call with a separate multi-call group before its results.
    manager.appendMessage(assistant([toolCall("b"), toolCall("c", "edit", "tail-edit.ts")]));
    reply(manager, "a", text("A".repeat(90_000)));
    reply(manager, "b", text("B".repeat(100_000)));
    reply(manager, "c", text("Normal sibling work must appear in the native summary."), {
      nestedCalls: { complete: true, calls: [{ id: "c/1", name: "write", arguments: { path: "nested.ts" }, status: "ok", durationMs: 1 }] },
    });
    const failed = manager.appendMessage({ ...assistant(text("Abandoned overflow attempt")), stopReason: "error" });
    manager.appendContextEdit(failed, null);
    const h = harness(manager);
    const result = await handleKeptTailBeforeCompact(eventFor(manager, first), h.context, h.pi);
    expect(result?.compaction?.firstKeptEntryId).toBe(first);
    expect(result?.compaction?.summary).not.toContain("omitted; raw entry");
    const prompt = JSON.stringify(h.requests[0]!.messages);
    expect(prompt).not.toMatch(/Normal sibling work|A{1000}|B{1000}|Abandoned overflow attempt/);
    expect(result?.compaction?.details).toMatchObject({ modifiedFiles: ["changed.ts"] });
    expect(h.appendEntry).not.toHaveBeenCalled();
  });

  it("rewinds a prepared summary that already contains the final tool group", async () => {
    const { manager } = fixture();
    reply(manager, "a", text("small first reply"));
    const next = manager.appendMessage(assistant([toolCall("b")]));
    reply(manager, "b", text("x".repeat(100_000)));
    const first = user(manager, "Retain this later request.");
    const h = harness(manager);
    const result = await handleKeptTailBeforeCompact(eventFor(manager, first), h.context, h.pi);
    expect(result?.compaction?.firstKeptEntryId).toBe(next);
    expect(result?.compaction?.summary).not.toContain("omitted; raw entry");
    const prompt = JSON.stringify(h.requests[0]!.messages);
    expect(prompt).toContain("small first reply");
    expect(prompt).not.toMatch(/x{1000}|b\.ts|Retain this later request/);
  });

  it("omits only earlier giants and keeps the latest parallel group without a marker", async () => {
    const { manager, first } = fixture();
    const giant = reply(manager, "a", text("x".repeat(100_000)), { details: { toolContextGuard: { spillPath: "earlier.json" } } });
    const group = manager.appendMessage(assistant([toolCall("b"), toolCall("c")]));
    reply(manager, "b", text("y".repeat(90_000)));
    reply(manager, "c", text("Last normal parallel sibling"));
    const before = JSON.stringify(manager.getEntries());
    const h = harness(manager);
    const result = await handleKeptTailBeforeCompact(eventFor(manager, first), h.context, h.pi);
    expect(h.appendEntry).not.toHaveBeenCalled();
    expect(result!.compaction!.firstKeptEntryId).toBe(group);
    expect(result!.compaction!.summary).toContain(`raw entry ${giant} kept in the session file; tool call "a"; Full output saved to: "earlier.json"`);
    expect(JSON.stringify(h.requests[0]!.messages)).not.toMatch(/Last normal parallel sibling|y{1000}/);
    expect(JSON.stringify(manager.getEntries())).toBe(before);
    const compaction = result!.compaction!;
    manager.appendCompaction(compaction.summary, compaction.firstKeptEntryId, compaction.tokensBefore, compaction.details, true, compaction.usage);
    expect(JSON.stringify(manager.buildSessionContext())).not.toContain("x".repeat(1000));
    expect(manager.getEntry(giant)).toMatchObject({ message: { content: text("x".repeat(100_000)) } });
  });

  it.each(["tool-group stop", "summary failure"])("leaves a %s unmarked even below the model threshold", async cause => {
    const { manager, first } = fixture();
    reply(manager, "a", text("x".repeat(100_000)));
    const h = harness(manager);
    const abort = vi.fn();
    let handler!: (event: SessionBeforeCompactEvent, context: ExtensionContext) => unknown;
    const pi = { ...h.pi, on(name: string, callback: typeof handler) { if (name === "session_before_compact") handler = callback; } } as unknown as ExtensionAPI;
    registerCompactionHook(pi, { getEngine: () => "fabric", getThresholdTokens: () => 100_000 });
    const event = eventFor(manager, first);
    event.reason = "threshold";
    if (cause === "tool-group stop") event.preparation.settings.reserveTokens = 110_000;
    else h.auth.mockResolvedValue({ ok: false, error: "summary auth denied" } as never);
    expect(await handler(event, { ...h.context, abort })).toStrictEqual({ cancel: true });
    if (cause === "tool-group stop") expect(abort).toHaveBeenCalledOnce();
    else expect(h.auth).toHaveBeenCalledOnce();
  });

  it("stops when the group fits alone but the rendered summary exceeds the window", async () => {
    const { manager, first } = fixture();
    reply(manager, "a", text("x".repeat(100_000)));
    const h = harness(manager);
    const event = eventFor(manager, first);
    event.preparation.settings.reserveTokens = 128_000 - 25_030;
    expect(await handleKeptTailBeforeCompact(event, h.context, h.pi)).toEqual({ cancel: true });
    expect(h.requests).toHaveLength(1);
    expect(h.notify).toHaveBeenCalledWith(expect.stringMatching(/Cannot fit.*tool-call group/), "warning");
  });

  it.each(["auth", "cancel", "summary", "summary-aborted"] as const)("vetoes %s failure without an unsafe native fallback or boundary append", async failure => {
    const { manager, first } = fixture();
    reply(manager, "a", text("x".repeat(100_000)));
    const h = harness(manager);
    const event = eventFor(manager, first);
    if (failure === "auth") h.auth.mockResolvedValue({ ok: false, error: "summary auth denied" } as never);
    if (failure === "cancel") {
      const operation = new AbortController();
      event.signal = operation.signal;
      h.auth.mockImplementation(async () => { operation.abort(); return { ok: true } as never; });
    }
    const summaryFailure = failure === "summary" || failure === "summary-aborted";
    if (summaryFailure) h.streamSimple.mockImplementation(() => {
      const stream = createAssistantMessageEventStream();
      const stopReason = failure === "summary" ? "error" as const : "aborted" as const;
      const response = { ...assistant(text("Incomplete summary")), stopReason, errorMessage: "401 summary denied" };
      stream.push({ type: "error", reason: stopReason, error: response }); stream.end(); return stream;
    });
    const before = JSON.stringify(manager.getEntries());
    const result = await handleKeptTailBeforeCompact(event, h.context, h.pi);
    expect(result).toEqual({ cancel: true });
    expect(h.appendEntry).not.toHaveBeenCalled();
    expect(JSON.stringify(manager.getEntries())).toBe(before);
    expect(h.streamSimple).toHaveBeenCalledTimes(summaryFailure ? 1 : 0);
    expect(h.notify).toHaveBeenCalledWith(expect.stringContaining("Kept-tail compaction stopped"), "error");
  });

  it.each([registerCompactionHook, registerLazyCompactionHook])("runs before either current engine and before threshold vetoes (%#)", async register => {
    const { manager, first } = fixture();
    reply(manager, "a", text("x".repeat(100_000)));
    user(manager, "kept");
    const h = harness(manager);
    let handler!: (event: SessionBeforeCompactEvent, context: ExtensionContext) => unknown;
    const pi = { ...h.pi, on(name: string, callback: typeof handler) { if (name === "session_before_compact") handler = callback; } } as unknown as ExtensionAPI;
    register(pi, { getEngine: () => "pi", getThresholdTokens: () => 1_000_000 });
    const event = eventFor(manager, first); event.reason = "threshold";
    const result = await handler(event, h.context);
    expect(result).toMatchObject({ compaction: { firstKeptEntryId: first } });
  });
});
