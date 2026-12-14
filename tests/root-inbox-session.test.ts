import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai";
import {
  createAgentSession,
  DefaultResourceLoader,
  ModelRuntime,
  SessionManager,
  type AgentSession,
} from "@earendil-works/pi-coding-agent";
import { afterEach, describe, expect, it, vi } from "vitest";

// smarty-dev#754 §3.2 step 3 in a real Pi session with the built Fabric: a work event addressed to
// this Main that no steer delivered reaches it with its next turn, once.
const fabricEntry = path.resolve("dist/index.js");
const built = fs.existsSync(fabricEntry);
const HOST_CAPABILITIES_KEY = Symbol.for("pi-fabric.test.hostCapabilities");
const INBOX_MANAGER_KEY = Symbol.for("pi-fabric.test.inboxManagerObserver");
const ENV_KEYS = ["PI_FABRIC_MESH_ROOT", "PI_CODING_AGENT_DIR", "PI_FABRIC_INBOX_WAKE_MS", "PI_FABRIC_INBOX_WAKE_COOLDOWN_MS"] as const;

describe.skipIf(!built)("the root inbox in a real Pi session", () => {
  const roots: string[] = [];
  const sessions: AgentSession[] = [];
  const saved = Object.fromEntries(ENV_KEYS.map((key) => [key, process.env[key]]));
  afterEach(async () => {
    for (const session of sessions.splice(0)) {
      // dispose() invalidates host contexts; it does not emit the extension shutdown
      // hook. Close Fabric's observers and delayed compiles before invalidating them.
      await session.extensionRunner.emit({ type: "session_shutdown", reason: "quit" });
      session.dispose();
    }
    for (const [key, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
    delete (globalThis as Record<symbol, unknown>)[HOST_CAPABILITIES_KEY];
    delete (globalThis as Record<symbol, unknown>)[INBOX_MANAGER_KEY];
  });

  // `wake`: the idle wake ticks every 100 ms with no cooldown (smarty-dev#1595); otherwise it
  // keeps its 15 s default and stays out of these short tests.
  const start = async (tokensPerSecond = 1_000, wake = false, extra: { persisted?: boolean; rpc?: boolean; extensionsBefore?: (root: string) => string[]; extensions?: (root: string) => string[]; warm?: boolean; wakeMs?: string; config?: unknown; optIn?: boolean } = {}) => {
    if (wake) {
      process.env.PI_FABRIC_INBOX_WAKE_MS = extra.wakeMs ?? "100";
      process.env.PI_FABRIC_INBOX_WAKE_COOLDOWN_MS = "0";
    } else {
      delete process.env.PI_FABRIC_INBOX_WAKE_MS;
      delete process.env.PI_FABRIC_INBOX_WAKE_COOLDOWN_MS;
    }
    const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-inbox-session-")));
    roots.push(root);
    const agentDir = path.join(root, "agent");
    fs.mkdirSync(agentDir, { recursive: true });
    // The idle wake needs a Pi that queues a triggered message behind a live preflight. This Pi
    // predates that capability, so a test injects it; `optIn: false` leaves it absent.
    const capabilities = globalThis as Record<symbol, unknown>;
    if (wake && extra.optIn !== false) capabilities[HOST_CAPABILITIES_KEY] = { triggeredMessageQueuesBehindPreflight: true, promptPendingVisible: true };
    else delete capabilities[HOST_CAPABILITIES_KEY];
    fs.writeFileSync(path.join(agentDir, "fabric.json"), JSON.stringify(extra.config ?? {}));
    const meshRoot = path.join(root, "mesh");
    process.env.PI_FABRIC_MESH_ROOT = meshRoot;
    process.env.PI_CODING_AGENT_DIR = agentDir;
    const faux = fauxProvider({ tokensPerSecond });
    const modelRuntime = await ModelRuntime.create({ modelsPath: null, refreshOnCreate: false, authPath: path.join(root, "auth.json") });
    modelRuntime.registerNativeProvider(faux.provider);
    const loader = new DefaultResourceLoader({
      cwd: root, agentDir, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
      additionalExtensionPaths: [...(extra.extensionsBefore?.(root) ?? []), fabricEntry, ...(extra.extensions?.(root) ?? [])],
    });
    await loader.reload();
    const { session } = await createAgentSession({
      cwd: root, agentDir, modelRuntime, model: faux.getModel(), resourceLoader: loader,
      sessionManager: extra.persisted ? SessionManager.create(root, path.join(root, "sessions")) : SessionManager.inMemory(root),
    });
    sessions.push(session);
    // The SDK emits reload's session_start only when an embedder binding remains installed.
    // An agent's followUp to its own Main is admitted only in an interactive or RPC binding.
    await session.bindExtensions({ ...(extra.rpc ? { mode: "rpc" as const } : {}), shutdownHandler: async () => {} });
    const inboxMessages = () => session.messages.filter((message) =>
      message.role === "custom" && (message as { customType?: string }).customType === "pi-fabric-inbox");
    // A peer's shadow record from two minutes ago, whose steer never arrived.
    const missedWork = (text: string, to: string | null = `session:${session.sessionManager.getSessionId()}`, ageMs = 120_000, kind = "handoff", deliveryId?: string) => {
      const id = randomUUID();
      const log = path.join(meshRoot, "events.jsonl");
      const lines = fs.existsSync(log) ? fs.readFileSync(log, "utf8").trim().split("\n").filter(Boolean) : [];
      const sequence = (lines.length ? (JSON.parse(lines.at(-1)!) as { sequence: number }).sequence : 0) + 1;
      fs.appendFileSync(log, `${JSON.stringify({
        id, sequence, topic: "fleet.work.pi-fabric.1", kind,
        from: { id: "session:peer", name: "main", kind: "main", sessionId: "peer" },
        ...(to ? { to } : {}),
        text, data: { ref: "Smarty-Pants-Inc/pi-fabric#1", key: text, ...(deliveryId ? { deliveryId } : {}) }, createdAt: Date.now() - ageMs,
      })}\n`);
      fs.writeFileSync(path.join(meshRoot, "sequence"), String(sequence));
      return id;
    };
    // The first turn activates Fabric; its settle starts the inbox at the present.
    if (extra.warm === false) return { session, faux, inboxMessages, missedWork, root, meshRoot, loader, modelRuntime };
    faux.setResponses([fauxAssistantMessage(fauxToolCall("fabric_exec", { code: "return 1" })), fauxAssistantMessage("ready")]);
    await session.prompt("start");
    expect(inboxMessages()).toEqual([]);
    return { session, faux, inboxMessages, missedWork, root, meshRoot, loader, modelRuntime };
  };

  it("acks isolated native handler drafts before reconcile, then delivers once across compaction and /reload", async () => {
    const managers: object[] = [];
    (globalThis as Record<symbol, unknown>)[INBOX_MANAGER_KEY] = (manager: object) => managers.push(manager);
    const { session, faux, missedWork, meshRoot, inboxMessages } = await start(100_000, false, {
      persisted: true,
      extensions: root => {
        const observer = path.join(root, "inbox-manager-observer.ts");
        fs.writeFileSync(observer, `export default function(pi) {
          pi.on("session_start", (_event, ctx) => globalThis[Symbol.for("pi-fabric.test.inboxManagerObserver")]?.(ctx.sessionManager));
        }`);
        return [observer];
      },
      extensionsBefore: root => {
        const adapter = path.join(root, "native-handler-isolation.ts");
        // npm Pi 1.1.0 passes the original reference. The installed pinned host isolates EACH
        // message_end handler draft; replay that real boundary on older CI hosts as well.
        fs.writeFileSync(adapter, `export default function(pi) {
          pi.on("message_end", event => event.message.role === "custom" && event.message.customType === "pi-fabric-inbox"
            ? { message: JSON.parse(JSON.stringify(event.message)) } : undefined);
        }`);
        return [adapter];
      },
    });
    session.setAutoCompactionEnabled(false);
    // This fixture is deliberately short; retain a recent turn rather than the default 20k tokens.
    session.settingsManager.applyOverrides({ compaction: { enabled: false, keepRecentTokens: 128 } });
    const { MeshStore } = await import("../src/mesh/store.js");
    const { eventReceipt } = await import("../src/topology/root-inbox-shared.js");
    const mesh = new MeshStore(meshRoot, 64 * 1024, 100);
    const key = "topology/inbox/" + createHash("sha256").update(`session:${session.sessionManager.getSessionId()}`).digest("hex").slice(0, 32);
    const delivered = () => new Set((mesh.get(key, { fresh: true })?.value as { delivered?: string[] } | undefined)?.delivered ?? []);
    const ids = () => session.sessionManager.getEntries().flatMap(entry => entry.type === "custom_message" && entry.customType === "pi-fabric-inbox"
      ? (entry.details as { ids?: string[] })?.ids ?? [] : []);
    try {
      const first = missedWork("native draft before normal turn");
      faux.setResponses([() => {
        // Before turn_end can hide the bug by committing the nonce-verified canonical receipt.
        expect(delivered().has(eventReceipt(first))).toBe(true);
        expect(ids()).toEqual([first]);
        return fauxAssistantMessage("processed first isolated delivery");
      }]);
      await session.prompt("receive native draft");
      faux.setResponses([fauxAssistantMessage("nothing duplicated")]);
      await session.prompt("normal turn after delivery");
      expect(ids()).toEqual([first]);
      // Real bounded tool output gives the default Fabric compactor useful completed context.
      faux.setResponses([
        fauxAssistantMessage(fauxToolCall("fabric_exec", { code: 'return "SYNTHETIC_COMPLETED_CONTEXT ".repeat(1600);' })),
        fauxAssistantMessage("completed synthetic setup"),
      ]);
      await session.prompt("complete synthetic setup before compaction");
      faux.setResponses([fauxAssistantMessage("## Progress\nProcessed first isolated delivery.\n## Next Steps\nWait for new work.")]);
      await session.compact();
      expect(session.sessionManager.getEntries().some(entry => entry.type === "compaction")).toBe(true);
      const second = missedWork("native draft after compaction");
      faux.setResponses([() => {
        expect(delivered().has(eventReceipt(second))).toBe(true);
        return fauxAssistantMessage("processed after compaction");
      }]);
      await session.prompt("receive after compaction");
      expect(ids()).toEqual([first, second]);
      type Custody = { sessionId: string; receipts: Map<string, object>; consumed: WeakSet<object> };
      const custody = () => (globalThis as Record<symbol, WeakMap<object, Custody>>)[Symbol.for("pi-fabric.rootInboxReceiptIssuers.v1")]?.get(managers.at(-1)!);
      const beforeReload = custody();
      const nonce = (inboxMessages().at(-1) as { details: { nonce: string } }).details.nonce;
      expect(beforeReload?.sessionId).toBe(session.sessionManager.getSessionId());
      const snapshot = beforeReload!.receipts.get(nonce)!;
      expect(snapshot).toBeDefined();
      expect(beforeReload!.consumed.has(snapshot)).toBe(true);
      await session.reload(); // Actual SDK reload: shutdown, reload extension modules, session_start.
      expect(managers).toHaveLength(2);
      expect(managers[1]).toBe(managers[0]);
      expect(custody()).toBe(beforeReload); // Real reloaded modules share custody.
      expect(custody()?.receipts.get(nonce)).toBe(snapshot);
      expect(custody()?.consumed.has(snapshot)).toBe(true);
      const third = missedWork("native draft after reload");
      faux.setResponses([fauxAssistantMessage(fauxToolCall("fabric_exec", { code: "return 1" })), () => {
        expect(delivered().has(eventReceipt(third))).toBe(true);
        return fauxAssistantMessage("processed after reload");
      }, fauxAssistantMessage("settled")]);
      await session.prompt("activate and receive after reload");
      expect(ids()).toEqual([first, second, third]);
      faux.setResponses([fauxAssistantMessage("no lost or repeated work")]);
      await session.prompt("verify after reload");
      expect(ids()).toEqual([first, second, third]);
      expect(new Set(ids()).size).toBe(3);
      expect(inboxMessages().length).toBeGreaterThan(0);
    } finally { mesh.closeState(); }
  }, 60_000);

  it("projects 160 retained same-nonce inbox copies once after native tree navigation and same-manager reload", async () => {
    const { session, faux, missedWork, inboxMessages } = await start(100_000, false, { persisted: true });
    session.setAutoCompactionEnabled(false);
    session.setAutoRetryEnabled(false);
    const manager = session.sessionManager;
    const away = manager.getLeafId()!;
    expect(manager.getEntry(away)).toMatchObject({ type: "message", message: { role: "assistant" } });
    const old = missedWork("one genuine delivery retained in many native entries");
    faux.setResponses([fauxAssistantMessage("received the original delivery")]);
    await session.prompt("receive the missed work");
    expect(inboxMessages()).toHaveLength(1);
    const issued = inboxMessages()[0] as unknown as {
      customType: string; content: string; display: boolean;
      details: { nonce: string; ids: string[] };
    };
    expect(issued.details.ids).toEqual([old]);
    expect(issued.details.nonce).toEqual(expect.any(String));
    const N = 160;
    // One original plus N-1 exact retained copies, not N newly published work events.
    const calls = faux.state.callCount;
    for (let index = 1; index < N; index++) {
      await session.sendCustomMessage(structuredClone({
        customType: issued.customType, content: issued.content, display: issued.display, details: issued.details,
      }), { triggerTurn: false });
    }
    expect(faux.state.callCount).toBe(calls);
    const inboxEntries = (source = manager) => source.getEntries().flatMap(entry =>
      entry.type === "custom_message" && entry.customType === "pi-fabric-inbox" ? [entry] : []);
    const retained = inboxEntries();
    expect(retained).toHaveLength(N);
    const assertHistory = (fresh: string[]) => {
      // Read both native canonical history and its persisted file: projection must never delete traces.
      for (const source of [manager, SessionManager.open(manager.getSessionFile()!)]) {
        const entries = inboxEntries(source);
        const copies = entries.filter(entry => (entry.details as { ids: string[] }).ids.includes(old));
        expect(copies.map(entry => entry.id)).toEqual(retained.map(entry => entry.id));
        expect(copies).toHaveLength(N);
        for (const copy of copies) {
          expect(copy.content).toBe(issued.content);
          expect(copy.details).toEqual(issued.details);
        }
        // Any runtime reissuance, even with a fresh nonce, creates an extra canonical entry/ID.
        expect(entries.flatMap(entry => (entry.details as { ids: string[] }).ids))
          .toEqual([...Array.from({ length: N }, () => old), ...fresh]);
      }
    };
    assertHistory([]);
    faux.setResponses([fauxAssistantMessage("assistant leaf after every retained copy")]);
    await session.prompt("anchor all retained copies");
    const back = manager.getLeafId()!;
    // Selecting a custom_message rewinds to its parent. Select an assistant AFTER all copies instead.
    expect(manager.getEntry(back)).toMatchObject({ type: "message", message: { role: "assistant" } });
    expect((await session.navigateTree(away, { summarize: false })).cancelled).toBe(false);
    expect(manager.getBranch().filter(entry => entry.type === "custom_message" && entry.customType === "pi-fabric-inbox"))
      .toHaveLength(0);
    expect((await session.navigateTree(back, { summarize: false })).cancelled).toBe(false);
    expect(manager.getBranch().filter(entry => entry.type === "custom_message" && entry.customType === "pi-fabric-inbox"))
      .toHaveLength(N);
    const infer = async (prompt: string, activate = false) => {
      const requests: string[][] = [];
      const respond = (context: { messages: readonly unknown[] }) => {
        const texts = context.messages.flatMap(message => {
          const content = (message as { content?: unknown }).content;
          return typeof content === "string" ? [content] : Array.isArray(content)
            ? content.flatMap(part => part?.type === "text" && typeof part.text === "string" ? [part.text] : []) : [];
        });
        // Count shown XML rows, not IDs in receipt metadata or the pre-projection session.messages.
        requests.push([...texts.join("\n").matchAll(/<event id="([^"]+)"/g)].map(match => match[1]!));
        return fauxAssistantMessage(activate && requests.length === 1
          ? fauxToolCall("fabric_exec", { code: "return 1" }) : "observed the projected inbox");
      };
      const before = faux.state.callCount;
      faux.setResponses(activate ? [respond, respond] : [respond]);
      await session.prompt(prompt);
      expect.soft(faux.state.callCount - before).toBe(activate ? 2 : 1);
      expect.soft(requests).toHaveLength(activate ? 2 : 1);
      // Soft assertions keep the real reload reachable on a broken bundle (expected: N rows).
      for (const rows of requests) expect.soft(rows.filter(id => id === old), prompt).toHaveLength(1);
      return requests;
    };
    const fresh = missedWork("unrelated work after native tree navigation");
    const treeRequests = await infer("inspect retained inbox after native tree navigation");
    expect.soft(treeRequests.at(-1)?.filter(id => id === fresh)).toHaveLength(1);
    assertHistory([fresh]);
    await session.reload(); // Real SDK shutdown/reload/session_start, retaining the same manager.
    expect(session.sessionManager).toBe(manager);
    session.setAutoCompactionEnabled(false);
    session.setAutoRetryEnabled(false);
    await infer("reactivate Fabric after same-manager reload", true);
    assertHistory([fresh]);
    const newer = missedWork("unrelated work after same-manager reload");
    const reloadRequests = await infer("inspect retained inbox and fresh work after reload");
    expect.soft(reloadRequests.at(-1)?.filter(id => id === newer)).toHaveLength(1);
    assertHistory([fresh, newer]);
  }, 60_000);

  it("does not cache a failed native session append before its shadow, then delivers once after reload (F5)", async () => {
    const h = await start(1_000, false, { persisted: true });
    const { session, faux, root, meshRoot, loader, modelRuntime } = h;
    const file = session.sessionManager.getSessionFile()!;
    const backup = `${file}.backup`;
    const { MeshStore } = await import("../src/mesh/store.js");
    const mesh = new MeshStore(meshRoot, 64 * 1024, 100);
    const key = "topology/inbox/" + createHash("sha256").update(`session:${session.sessionManager.getSessionId()}`).digest("hex").slice(0, 32);
    const receipts = () => (mesh.get(key, { fresh: true })?.value as { delivered?: unknown[] } | undefined)?.delivered ?? [];
    const before = receipts();
    const carrier = () => session.sendCustomMessage({
      customType: "pi-fabric-agent-message", content: "native write failed", display: true,
      details: { id: "failed-native", from: { id: "session:peer" }, data: { key: "retry unseen work", deliveryId: "delivery:retry-unseen-work" } },
    }, { triggerTurn: false });
    const carried = () => session.sessionManager.getEntries().some(entry => entry.type === "custom_message" &&
      entry.customType === "pi-fabric-agent-message");
    const entries = session.sessionManager.getEntries();
    const leaf = session.sessionManager.getLeafId();
    fs.renameSync(file, backup);
    fs.mkdirSync(file); // The real append fails with EISDIR.
    try {
      await expect(carrier()).rejects.toThrow();
      // Pi 1.10 rolls the in-memory index back when the real append fails.
      expect(session.sessionManager.getEntries()).toEqual(entries);
      expect(session.sessionManager.getLeafId()).toBe(leaf);
    } finally {
      fs.rmSync(file, { recursive: true });
      fs.renameSync(backup, file);
    }
    // Also exercise the older failure state: a carrier visible in memory but
    // absent from the persisted session. Keep the divergent trace intact.
    fs.copyFileSync(file, backup);
    await carrier();
    fs.renameSync(file, `${file}.unconfirmed`);
    fs.renameSync(backup, file);
    expect(carried()).toBe(true);
    // Drain at turn start before the shadow exists. In-memory failed entries are not receipts.
    faux.setResponses([fauxAssistantMessage("drained before shadow")]);
    await session.prompt("drain before shadow");
    expect(receipts()).toEqual(before);
    expect(fs.readFileSync(file, "utf8")).not.toContain("failed-native");
    h.missedWork("retry unseen work", undefined, 120_000, "handoff", "delivery:retry-unseen-work");
    await session.extensionRunner.emit({ type: "session_shutdown", reason: "quit" });
    session.dispose();
    sessions.splice(sessions.indexOf(session), 1);
    await loader.reload();
    const { session: reloaded } = await createAgentSession({
      cwd: root, agentDir: path.join(root, "agent"), modelRuntime, model: faux.getModel(), resourceLoader: loader,
      sessionManager: SessionManager.open(file),
    });
    sessions.push(reloaded);
    await reloaded.bindExtensions({});
    // Reopened Fabric is lazy until its first real tool call, as at initial startup.
    faux.setResponses([fauxAssistantMessage(fauxToolCall("fabric_exec", { code: "return 1" })),
      fauxAssistantMessage("recovered work"), fauxAssistantMessage("noted recovery")]);
    await reloaded.prompt("retry");
    const inbox = () => reloaded.sessionManager.getEntries().filter(entry => entry.type === "custom_message" && entry.customType === "pi-fabric-inbox");
    expect(inbox()).toHaveLength(1);
    expect(JSON.stringify(inbox()[0])).toContain("retry unseen work");
    expect(receipts().length).toBeGreaterThan(before.length);
    h.missedWork("retry unseen work", undefined, 120_000, "handoff", "delivery:retry-unseen-work"); // The explicit delivery identity marks a true shadow.
    faux.setResponses([fauxAssistantMessage("no duplicate")]);
    await reloaded.prompt("redelivery");
    expect(inbox()).toHaveLength(1);
  }, 60_000);

  it("summarises a 20-hour backlog once at turn start without injecting work or chaining turns (#3036)", async () => {
    const { session, faux, inboxMessages, missedWork } = await start();
    for (let index = 0; index < 45; index++) missedWork(`stale shadow ${index}`, undefined, 20 * 60 * 60_000, "progress");
    let inferences = 0;
    faux.setResponses([() => { inferences++; return fauxAssistantMessage("next"); },
      () => { inferences++; return fauxAssistantMessage("unwanted backlog wake"); }]);
    await session.prompt("next");
    expect(inboxMessages()).toEqual([]);
    expect(inferences).toBe(1);
    const summaries = () => session.messages.filter(message => message.role === "custom" &&
      (message as { customType?: string }).customType === "pi-fabric-inbox-summary");
    expect(summaries()).toHaveLength(1);
    expect((summaries()[0] as { content: string }).content).toBe("Fabric inbox: skipped 45 addressed shadows older than 7200000 ms; no stale work injected.");
    faux.setResponses([fauxAssistantMessage("again")]);
    await session.prompt("again");
    expect(summaries()).toHaveLength(1);
    expect(inboxMessages()).toEqual([]);
  }, 60_000);

  it("summarises stale-only idle work without starting a model turn (#3036)", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(1_000, true);
    let inferences = 0;
    faux.setResponses([() => { inferences++; return fauxAssistantMessage("must not wake"); }]);
    for (let index = 0; index < 45; index++) missedWork(`idle stale shadow ${index}`, undefined, 20 * 60 * 60_000, "progress");
    const summaries = () => session.sessionManager.getEntries().filter(entry => entry.type === "custom_message" &&
      entry.customType === "pi-fabric-inbox-summary");
    const deadline = Date.now() + 10_000;
    while (summaries().length === 0 && inferences === 0 && Date.now() < deadline) await new Promise(resolve => setTimeout(resolve, 50));
    expect(inferences).toBe(0);
    expect(summaries()).toHaveLength(1);
    expect(inboxMessages()).toEqual([]);
    await new Promise(resolve => setTimeout(resolve, 300));
    expect(summaries()).toHaveLength(1);
    expect(inferences).toBe(0);
    expect(session.isStreaming).toBe(false);
  }, 60_000);

  it("delivers a three-hour-old addressed answer to Main with its age, only once (#4313)", async () => {
    const { session, faux, inboxMessages, missedWork } = await start();
    missedWork("BLOCKED: lane needs Main", undefined, 3 * 60 * 60_000, "answer");
    faux.setResponses([() => {
      expect(inboxMessages()).toHaveLength(1);
      const content = JSON.stringify(inboxMessages()[0]);
      expect(content).toContain("(delivered late: created ");
      expect(content).toContain("3 h ago) BLOCKED: lane needs Main");
      return fauxAssistantMessage("seen blocker");
    }]);
    await session.prompt("drain old results");
    faux.setResponses([fauxAssistantMessage("no duplicate")]);
    await session.prompt("drain again");
    expect(inboxMessages()).toHaveLength(1);
  }, 60_000);

  it("brings a missed work event to the next turn, and only once", async () => {
    const { session, faux, inboxMessages, missedWork } = await start();
    missedWork("Review pi-fabric#1 when you can.");
    let inferences = 0;
    faux.setResponses([() => {
      inferences++;
      // Hook-enqueued nextTurn delivery must join this first inference, not a later wake.
      expect(inboxMessages()).toHaveLength(1);
      expect(JSON.stringify(inboxMessages()[0])).toContain("Review pi-fabric#1 when you can.");
      return fauxAssistantMessage("noted");
    }, () => { inferences++; return fauxAssistantMessage("unexpected extra wake"); }]);
    await session.prompt("next");
    expect(inferences).toBe(1);
    expect(inboxMessages()).toHaveLength(1);
    expect(JSON.stringify(inboxMessages()[0])).toContain("Review pi-fabric#1 when you can.");
    faux.setResponses([fauxAssistantMessage("again")]);
    await session.prompt("and again");
    expect(inboxMessages()).toHaveLength(1);
  }, 60_000);

  it("shows a sequence-31 blocker first and retains unseen overflow through a failed real turn (#12356)", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(100_000, false, { persisted: true });
    session.setAutoRetryEnabled(false);
    const info = Array.from({ length: 30 }, (_, index) =>
      missedWork(`priority-info-${index}`, undefined, 0, "info"));
    const blocked = missedWork("priority-blocked-31", undefined, 0, "blocked");
    const ids = () => inboxMessages().flatMap(message =>
      (message as { details?: { ids?: string[] } }).details?.ids ?? []);
    let firstContext: unknown;
    faux.setResponses([(context) => {
      firstContext = context.messages;
      expect(ids()).toEqual([blocked, ...info.slice(0, 7)]);
      for (const id of info.slice(7)) expect(JSON.stringify(context.messages)).not.toContain(id);
      return fauxAssistantMessage("pause after seeing only the rendered rows", {
        stopReason: "error", errorMessage: "test failure without automatic retry",
      });
    }]);
    await session.prompt("show actionable work first");
    expect(JSON.stringify(firstContext)).toContain(blocked);
    expect(ids()).toEqual([blocked, ...info.slice(0, 7)]);
    // A failed turn acknowledges what actually entered inference, never its overflow summary.
    // The next explicit prompt must still deliver all 23 unseen infos, without replaying the eight.
    faux.setResponses(Array.from({ length: 6 }, () => fauxAssistantMessage("read the remaining work")));
    await session.prompt("resume and drain retained work");
    expect(ids()).toHaveLength(31);
    expect(new Set(ids())).toEqual(new Set([blocked, ...info]));
    faux.setResponses([fauxAssistantMessage("nothing repeated")]);
    await session.prompt("check once more");
    expect(ids()).toHaveLength(31);
  }, 60_000);

  it("bounds an XML-heavy all-action backlog across a failed real turn without losing withheld rows (#12356)", async () => {
    const { session, faux, inboxMessages, missedWork, meshRoot } = await start(100_000, false, { persisted: true });
    session.setAutoRetryEnabled(false);
    session.setAutoCompactionEnabled(false);
    const shared = await import("../src/topology/root-inbox-shared.js");
    const { MeshStore } = await import("../src/mesh/store.js");
    const mesh = new MeshStore(meshRoot, 64 * 1024, 1_000);
    const key = "topology/inbox/" + createHash("sha256").update(`session:${session.sessionManager.getSessionId()}`).digest("hex").slice(0, 32);
    const input = Array.from({ length: 280 }, (_, index) => {
      // Exactly 4 KiB before XML escaping; interleaving kinds defeats sequence-only ordering.
      const prefix = `action-backlog-${index.toString().padStart(3, "0")}:`;
      const text = prefix + "<>&".repeat(1_366).slice(0, 4 * 1024 - prefix.length);
      // Mature missed work is past main's intentionally retained 60-second steer grace.
      return missedWork(text, undefined, 120_000, ["handoff", "ask", "blocked"][index % 3]);
    });
    const inputSet = new Set<string>(input);
    const events = mesh.read({ after: 0, limit: 1_000 }).filter(event => inputSet.has(event.id));
    expect(events).toHaveLength(input.length);
    const expected = [...events].sort(shared.compareRootInboxEvents).map(event => event.id);
    const byId = new Map(events.map(event => [event.id, event]));
    type Carrier = { content: string; details: { nonce: string; ids: string[]; receipts: string[] } };
    const carriers = () => inboxMessages() as unknown as Carrier[];
    const issuedIds = () => carriers().flatMap(carrier => carrier.details.ids);
    // This fixture contains action events only. The budget covers the rendered event rows
    // and their joining newlines, not carrier wrappers, overflow summaries or retained history.
    const renderedRowBytes = (contents: readonly string[]) => contents.reduce((total, content) => total +
      [...content.matchAll(/<event [\s\S]*?<\/event>\n/g)]
        .reduce((sum, match) => sum + Buffer.byteLength(match[0]), 0), 0);
    const snapshots: Array<{ context: string; contextCarriers: string[]; issued: Carrier[] }> = [];
    let captured = 0;
    const capture = (messages: readonly unknown[]) => {
      const text = messages.flatMap(message => {
        const content = (message as { content?: unknown }).content;
        return typeof content === "string" ? [content] : Array.isArray(content)
          ? content.flatMap(part => part?.type === "text" && typeof part.text === "string" ? [part.text] : []) : [];
      });
      const all = carriers();
      snapshots.push({ context: JSON.stringify(messages), contextCarriers: text.filter(value => value.includes("<fabric-inbox ")),
        issued: structuredClone(all.slice(captured)) });
      captured = all.length;
    };
    try {
      faux.setResponses([(context) => {
        capture(context.messages);
        return fauxAssistantMessage("failed after consuming only this bounded carrier", {
          stopReason: "error", errorMessage: "test failure without automatic retry",
        });
      }]);
      await session.prompt("show the oversized action backlog");
      expect(snapshots).toHaveLength(1);
      expect(session.messages.at(-1)).toMatchObject({
        stopReason: "error", errorMessage: "test failure without automatic retry",
      });
      const first = snapshots[0]!;
      const firstIds = first.issued.flatMap(carrier => carrier.details.ids);
      const firstContextRowBytes = renderedRowBytes(first.contextCarriers);
      const firstIssuedRowBytes = renderedRowBytes(first.issued.map(carrier => carrier.content));
      // Measure action rows in the actual first model request, not rootInboxBudget's own
      // predicted selection. No earlier inbox history exists in this first request.
      // Keep the literal so the unfixed bundle fails on measured row bytes even before
      // the sibling's new exported constant exists in this source-only regression seed.
      expect(firstContextRowBytes).toBeGreaterThan(0);
      expect(firstContextRowBytes).toBeLessThanOrEqual(128 * 1024);
      expect(shared.INBOX_INJECT_MAX_ACTION_RENDERED_BYTES).toBe(128 * 1024);
      expect(firstIssuedRowBytes).toBe(firstContextRowBytes);
      expect(firstIssuedRowBytes).toBeLessThanOrEqual(shared.INBOX_INJECT_MAX_ACTION_RENDERED_BYTES);
      expect(firstIds.length).toBeGreaterThan(0);
      expect(firstIds.length).toBeLessThan(input.length);
      expect(firstIds).toEqual(expected.slice(0, firstIds.length));
      expect(issuedIds()).toEqual(firstIds);
      const shown = new Set(firstIds);
      const state = mesh.get(key, { fresh: true })!.value as {
        after: number; ackedThrough?: number; acked?: Array<[string, number]>; delivered?: string[];
      };
      const durableAcks = new Set(state.acked?.map(([id]) => id));
      const durableReceipts = new Set(state.delivered ?? []);
      for (const event of events) {
        const acknowledged = durableAcks.has(event.id) || event.sequence <= Math.max(state.after, state.ackedThrough ?? 0);
        expect(acknowledged, event.id).toBe(shown.has(event.id));
        for (const receipt of shared.eventReceipts(event)) {
          expect(durableReceipts.has(receipt), receipt).toBe(shown.has(event.id));
          if (!shown.has(event.id)) expect(JSON.stringify(first.issued)).not.toContain(receipt);
        }
        if (!shown.has(event.id)) {
          expect(first.context).not.toContain(event.id);
          expect(JSON.stringify(first.issued)).not.toContain(event.id);
        }
      }
      // Continue the same persisted SDK session. Normal followUps may drain several batches
      // inside one prompt; explicit later prompts also cover a settle that retains overflow.
      faux.setResponses(Array.from({ length: input.length + 1 }, () => (context) => {
        capture(context.messages);
        return fauxAssistantMessage("read the next bounded batch");
      }));
      for (let turn = 0; issuedIds().length < input.length && turn < input.length; turn++) {
        const before = issuedIds().length;
        await session.prompt("resume retained action work");
        expect(issuedIds().length).toBeGreaterThan(before);
      }
      expect(issuedIds()).toHaveLength(input.length);
      expect(new Set(issuedIds()).size).toBe(input.length);
      expect(new Set(issuedIds())).toEqual(inputSet);
      for (const snapshot of snapshots) {
        // Main's active-turn grace/pinned prefix can affect cross-turn order (#12773).
        // Each actual offer still preserves the shared action priority and FIFO comparator.
        const offered = snapshot.issued.flatMap(carrier => carrier.details.ids).map(id => byId.get(id)!);
        expect(offered).toEqual([...offered].sort(shared.compareRootInboxEvents));
        // Bound only the newly issued action rows; full context legitimately retains old rows.
        expect(renderedRowBytes(snapshot.issued.map(carrier => carrier.content)))
          .toBeLessThanOrEqual(shared.INBOX_INJECT_MAX_ACTION_RENDERED_BYTES);
        for (const carrier of snapshot.issued) {
          expect(carrier.details.nonce).toEqual(expect.any(String));
          expect(snapshot.contextCarriers.some(text => text.includes(carrier.content))).toBe(true);
          expect([...carrier.content.matchAll(/<event id="([^"]+)"/g)].map(match => match[1]))
            .toEqual(carrier.details.ids);
          expect(carrier.details.receipts).toEqual(carrier.details.ids.flatMap(id => shared.eventReceipts(byId.get(id)!)));
        }
      }
      // Historical rows can remain in subsequent model contexts; exactly-once here means
      // one issued, rendered delivery per input ID, not removal of legitimate conversation history.
      const delivered = snapshots.flatMap(snapshot => snapshot.issued.flatMap(carrier => carrier.details.ids));
      expect(delivered).toHaveLength(input.length);
      expect(new Set(delivered)).toEqual(inputSet);
      const before = snapshots.length;
      faux.setResponses([(context) => { capture(context.messages); return fauxAssistantMessage("nothing repeated"); }]);
      await session.prompt("check the drained backlog once more");
      expect(snapshots).toHaveLength(before + 1);
      expect(snapshots.at(-1)!.issued).toEqual([]);
      expect(issuedIds()).toEqual(delivered);
    } finally { mesh.closeState(); }
  }, 60_000);

  it("reconciles 50 steer-driven turns inside one real run, without duplicate inbox IDs (#4313)", async () => {
    const { session, faux, inboxMessages, missedWork, meshRoot } = await start(100_000, false, { persisted: true });
    const { MeshStore } = await import("../src/mesh/store.js");
    const mesh = new MeshStore(meshRoot, 64 * 1024, 500);
    const rootId = `session:${session.sessionManager.getSessionId()}`;
    const key = "topology/inbox/" + createHash("sha256").update(rootId).digest("hex").slice(0, 32);
    const cursor = () => mesh.get(key, { fresh: true })!.value as { after: number; pending?: unknown };
    const ids = () => inboxMessages().flatMap(message => (message as { details?: { ids?: string[] } }).details?.ids ?? []);
    const first = missedWork("held at the first inference");
    const firstSequence = mesh.read({ after: 0, limit: 500 }).find(event => event.id === first)!.sequence;
    let second: string, third: string, inferences = 0, settled = 0;
    const unsubscribe = session.subscribe(event => { if (event.type === "agent_settled") settled++; });
    try {
      // One initial turn, 50 user steers, and at most two carrier turns per later event
      // (promotion and the original followUp, which drains without an event payload).
      const steerTurns = 50, maxInferences = 1 + steerTurns + 4;
      faux.setResponses(Array.from({ length: maxInferences }, (_, index) => async () => {
        const turn = index + 1; inferences++;
        expect(settled).toBe(0); // No fresh run or completed-settle escape hatch.
        if (turn === 1) second = missedWork("later work inside the same run");
        if (turn === 25) third = missedWork("more work inside the busy run");
        if (turn >= 2) expect(cursor().after).toBeGreaterThanOrEqual(firstSequence);
        if (turn <= steerTurns) await session.steer(`continue busy work ${turn}`);
        if (turn === 10) expect(ids()).toEqual([first, second]);
        if (turn === 35) {
          expect(ids()).toEqual([first, second, third]);
          expect(cursor().pending).toBeUndefined();
        }
        return fauxAssistantMessage(`busy turn ${turn}`);
      }));
      await session.prompt("keep working");
      expect(inferences).toBeGreaterThan(steerTurns);
      expect(inferences).toBeLessThanOrEqual(maxInferences);
      expect(settled).toBe(1);
      expect(ids()).toEqual([first, second!, third!]);
      expect(new Set(ids()).size).toBe(3);
      expect(cursor().pending).toBeUndefined();
    } finally { unsubscribe(); mesh.closeState(); }
  }, 60_000);

  // Pi reads its followUp queue only when the run would stop, so a carrier queued there waited
  // out a whole tool-driven run. It now goes in by the followUp drain's rule (followUpFlushMs).
  it.each([[1, 3, 5], [120_000, 14, 15]])("brings work addressed during a tool-driven run by the followUp drain's rule (flush %i ms: turns %i and %i)", async (followUpFlushMs, expectedTurn, secondTurn) => {
    const { session, faux, inboxMessages, missedWork, meshRoot } = await start(100_000, false, { persisted: true, config: { mesh: { followUpFlushMs } } });
    const { MeshStore } = await import("../src/mesh/store.js");
    const mesh = new MeshStore(meshRoot, 64 * 1024, 500);
    const rootId = `session:${session.sessionManager.getSessionId()}`;
    const key = "topology/inbox/" + createHash("sha256").update(rootId).digest("hex").slice(0, 32);
    const cursor = () => mesh.get(key, { fresh: true })!.value as { after: number; pending?: unknown };
    const ids = () => inboxMessages().flatMap(message => (message as { details?: { ids?: string[] } }).details?.ids ?? []);
    const toolTurns = 12;
    let receipt = "", second = "", inferences = 0, settled = 0, seenAt: number | undefined, secondAt: number | undefined;
    const unsubscribe = session.subscribe(event => { if (event.type === "agent_settled") settled++; });
    try {
      // Every turn is a tool call and nothing steers: the run never stops to read followUps.
      faux.setResponses(Array.from({ length: toolTurns + 8 }, (_, index) => () => {
        const turn = index + 1; inferences++;
        if (turn === 1) receipt = missedWork("request started", undefined, 120_000, "receipt");
        // Behind the first carrier's original in Pi's one-at-a-time followUp queue.
        if (turn === 3) second = missedWork("second request started", undefined, 120_000, "receipt");
        if (seenAt === undefined && ids().includes(receipt)) seenAt = turn;
        if (secondAt === undefined && ids().includes(second)) secondAt = turn;
        return turn <= toolTurns ? fauxAssistantMessage(fauxToolCall("fabric_exec", { code: "return 1" }))
          : fauxAssistantMessage(`done at turn ${turn}`);
      }));
      await session.prompt("keep working with tools");
      // Queued at turn 1's boundary; due by the next one, it goes in as a steer. Not yet due, it
      // waits for the run's end, as a held followUp command does.
      expect(seenAt).toBe(expectedTurn);
      expect(secondAt).toBe(secondTurn);
      expect(settled).toBe(1);
      expect(ids()).toEqual([receipt, second]);
      // Each original followUp drains once at the run's end, emptied when its steer went first;
      // none is re-sent while it waits behind the other in Pi's one-at-a-time queue.
      expect(inferences).toBe(toolTurns + 3);
      expect(cursor().pending).toBeUndefined();
    } finally { unsubscribe(); mesh.closeState(); }
  }, 60_000);

  it("commits a batch that ages into late delivery and then newer work during one tool-driven run", async () => {
    const followUpFlushMs = 90_000;
    const { session, faux, missedWork, meshRoot } = await start(100_000, false, {
      persisted: true, config: { mesh: { followUpFlushMs } },
    });
    session.setAutoCompactionEnabled(false);
    session.setAutoRetryEnabled(false);
    const { MeshStore } = await import("../src/mesh/store.js");
    const mesh = new MeshStore(meshRoot, 64 * 1024, 500);
    const rootId = `session:${session.sessionManager.getSessionId()}`;
    const key = "topology/inbox/" + createHash("sha256").update(rootId).digest("hex").slice(0, 32);
    const snapshot = () => {
      const cursor = mesh.get(key, { fresh: true })!.value as { after: number; pending?: { ids: string[]; through: number } };
      const entries = SessionManager.open(session.sessionManager.getSessionFile()!).getEntries();
      const receipts = entries.flatMap(entry => entry.type === "custom_message" && entry.customType === "pi-fabric-inbox"
        ? (entry.details as { ids: string[] }).ids : []);
      return { ...cursor, receipts };
    };
    let skew = 0;
    const now = Date.now.bind(Date);
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now() + skew);
    const send = vi.spyOn(session, "sendCustomMessage"); // Observe the send options without replacing native delivery.
    const old: string[] = [], newer: string[] = [];
    let queued: ReturnType<typeof snapshot> | undefined, promoted: typeof queued, beforeStop: typeof queued;
    let tools = 0, settled = 0, settledBeforeStop = -1;
    const unsubscribe = session.subscribe(event => {
      if (event.type === "tool_execution_end") tools++;
      if (event.type === "agent_settled") settled++;
    });
    try {
      const toolTurns = 12;
      faux.setResponses(Array.from({ length: toolTurns + 8 }, (_, index) => () => {
        const turn = index + 1;
        if (turn === 1) for (const kind of ["blocked", "handoff", "done", "answer"]) {
          // Initially fresh enough to queue as a followUp, and exempt from expiry once late.
          old.push(missedWork(`older ${kind}`, undefined, 2 * 60 * 60_000 - 30_000, kind));
        }
        if (turn === 2) queued = snapshot();
        if (turn === 3) for (const label of ["first", "second"]) newer.push(missedWork(`newer ${label}`, undefined, 0, "receipt"));
        if (turn === 4 || turn === 7) skew += followUpFlushMs + 5_000;
        if (turn === 6) promoted = snapshot();
        if (turn === toolTurns + 1) { beforeStop = snapshot(); settledBeforeStop = settled; }
        return turn <= toolTurns ? fauxAssistantMessage(fauxToolCall("fabric_exec", { code: "return 1" }))
          : fauxAssistantMessage("finished tool work");
      }));
      await session.prompt("keep working with tools");
      expect(tools).toBe(toolTurns);
      expect(settledBeforeStop).toBe(0);
      expect(settled).toBe(1);
      expect(queued?.pending?.ids).toEqual(old);
      expect(queued?.receipts).toEqual([]);
      expect(queued!.after).toBeLessThan(queued!.pending!.through);
      expect({
        pending: beforeStop?.pending?.ids.length ?? 0,
        lateReceipts: beforeStop?.receipts.filter(id => old.includes(id)).length,
        newerReceipts: beforeStop?.receipts.filter(id => newer.includes(id)).length,
      }, "inbox at the first stop").toEqual({ pending: 0, lateReceipts: 4, newerReceipts: 2 });
      expect(promoted?.after).toBeGreaterThanOrEqual(queued!.pending!.through);
      expect([...(promoted?.receipts ?? [])].sort()).toEqual([...old].sort());
      expect(beforeStop?.receipts).toEqual([...promoted!.receipts, ...newer]);
      const lateSteers = send.mock.calls.flatMap(([message, delivery]) =>
        message.customType === "pi-fabric-inbox" && String(message.content).includes("delivered late:") &&
        delivery?.deliverAs === "steer" && delivery.triggerTurn === false ? (message.details as { ids: string[] }).ids : []);
      expect(lateSteers.sort()).toEqual([...old].sort());
    } finally { unsubscribe(); send.mockRestore(); clock.mockRestore(); mesh.closeState(); }
  }, 60_000);

  // Both lanes due at one tool boundary keep send order: an agent followUp accepted before an
  // inbox event was published goes in first, and one published before it goes in after.
  it.each([true, false])("keeps send order across an agent followUp and inbox work due at one boundary (agent first: %s)", async (agentFirst) => {
    const { session, faux, inboxMessages, missedWork } = await start(100_000, false, { persisted: true, rpc: true, config: { mesh: { followUpFlushMs: 90_000 } } });
    const ids = () => inboxMessages().flatMap(message => (message as { details?: { ids?: string[] } }).details?.ids ?? []);
    let skew = 0, receipt = "", second = "", inferences = 0, settled = 0;
    const now = Date.now.bind(Date);
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now() + skew);
    const order = () => session.messages.flatMap(message => {
      const { role, customType, content, details } = message as { role?: string; customType?: string; content?: unknown; details?: { ids?: string[] } };
      if (customType === "pi-fabric-agent-message" && JSON.stringify(content).includes("agent follow-up")) return ["G"];
      if (role === "user" && JSON.stringify(content).includes("person follow-up")) return ["P"];
      if (customType === "pi-fabric-inbox") return (details?.ids ?? []).map(id => id === receipt ? "A" : id === second ? "B" : "?");
      return [];
    });
    const publishSecond = () => { second = missedWork("second request started", undefined, 0, "receipt"); };
    const unsubscribe = session.subscribe(event => {
      if (event.type === "agent_settled") settled++;
      // The agent followUp is accepted by turn 3's tool call; then 61 s pass, past the steer grace.
      if (inferences === 3 && event.type === "tool_execution_end") {
        if (agentFirst) publishSecond();
        skew += 61_000;
      }
    });
    try {
      faux.setResponses(Array.from({ length: 24 }, (_, index) => async () => {
        const turn = index + 1; inferences++;
        if (turn === 1) receipt = missedWork("request started", undefined, 120_000, "receipt");
        if (turn === 3 && !agentFirst) publishSecond();
        // Offered at turn 3's boundary, the second receipt is due with the agent followUp at turn 4's.
        if (turn === 4) skew += 95_000;
        if (turn === 6) await session.followUp("person follow-up");
        return turn <= 12 ? fauxAssistantMessage(fauxToolCall("fabric_exec", {
          code: turn === 3 ? 'return await agents.followUp({ id: "main", message: "agent follow-up" })' : "return 1",
        })) : fauxAssistantMessage(`done at turn ${turn}`);
      }));
      await session.prompt("keep working with tools");
      expect(order()).toEqual(agentFirst ? ["A", "G", "B", "P"] : ["A", "B", "G", "P"]);
      expect(settled).toBe(1);
      expect(ids()).toEqual([receipt, second]);
    } finally { unsubscribe(); clock.mockRestore(); }
  }, 60_000);

  // Two older agent followUps larger than one drain batch: the inbox receipt published after them
  // waits for the batch that is left, and the followUps sent after it wait for it in turn.
  it("keeps send order when older agent followUps exceed one drain batch", async () => {
    const { session, faux, missedWork } = await start(100_000, false, { persisted: true, rpc: true, config: { mesh: { followUpFlushMs: 90_000 } } });
    session.setAutoCompactionEnabled(false);
    let skew = 0, settled = 0;
    const now = Date.now.bind(Date);
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now() + skew);
    const receipts = new Map<string, string>(), sent: string[] = [];
    const publish = (label: string) => { receipts.set(missedWork(label, undefined, 0, "receipt"), label); sent.push(label); };
    const order = () => session.messages.flatMap(message => {
      const { role, customType, content, details } = message as { role?: string; customType?: string; content?: unknown; details?: { ids?: string[] } };
      if (customType === "pi-fabric-inbox") return (details?.ids ?? []).map(id => receipts.get(id) ?? "?");
      if (customType === "pi-fabric-agent-message") return Array.from(JSON.stringify(content).matchAll(/--(G\d)--/g), ([, label]) => label!);
      if (role === "user" && JSON.stringify(content).includes("--person--")) return ["P"];
      return [];
    });
    let beforeStop: string[] = [];
    const unsubscribe = session.subscribe(event => { if (event.type === "agent_settled") settled++; });
    try {
      faux.setResponses(Array.from({ length: 30 }, (_, index) => async () => {
        const turn = index + 1;
        if (turn === 1) publish("A");
        if (turn === 3) publish("B");
        if (turn === 4) publish("C");
        if (turn <= 4) sent.push(`G${turn}`); // accepted by this turn's tool call
        if (turn === 5) skew += 60_800; // every receipt passes the steer grace
        if (turn === 6) skew += 90_800; // all seven are due at one boundary
        if (turn === 11) { await session.followUp("--person--"); sent.push("P"); }
        if (turn === 16) beforeStop = order();
        const code = turn <= 4 ? `return await agents.followUp({ id: "main", message: "--G${turn}--" + "x".repeat(${turn <= 2 ? 34 * 1024 : 0}) })` : "return 1";
        return turn <= 16 ? fauxAssistantMessage(fauxToolCall("fabric_exec", { code })) : fauxAssistantMessage(`done at turn ${turn}`);
      }));
      await session.prompt("keep working with tools");
      expect(sent).toEqual(["A", "G1", "G2", "B", "G3", "C", "G4", "P"]);
      expect(beforeStop).toEqual(sent.slice(0, -1));
      expect(order()).toEqual(sent);
      expect(settled).toBe(1);
    } finally { unsubscribe(); clock.mockRestore(); }
  }, 60_000);

  // A slow turn while older followUps still drain is not a stuck queue: the receipt's backstop
  // restarts with each batch the drain hands over, so the receipt still comes after all of them.
  it("keeps a receipt behind older followUps that drain across a slow turn", async () => {
    const { session, faux, missedWork } = await start(100_000, false, { persisted: true, rpc: true, config: { mesh: { followUpFlushMs: 90_000 } } });
    session.setAutoCompactionEnabled(false);
    let skew = 0, settled = 0;
    const now = Date.now.bind(Date);
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now() + skew);
    const receipts = new Map<string, string>(), sent: string[] = [];
    const publish = (label: string) => { receipts.set(missedWork(label, undefined, 0, "receipt"), label); sent.push(label); };
    const order = () => session.messages.flatMap(message => {
      const { customType, content, details } = message as { customType?: string; content?: unknown; details?: { ids?: string[] } };
      if (customType === "pi-fabric-inbox") return (details?.ids ?? []).map(id => receipts.get(id) ?? "?");
      return customType === "pi-fabric-agent-message" ? Array.from(JSON.stringify(content).matchAll(/--(G\d)--/g), ([, label]) => label!) : [];
    });
    const unsubscribe = session.subscribe(event => { if (event.type === "agent_settled") settled++; });
    try {
      faux.setResponses(Array.from({ length: 30 }, (_, index) => async () => {
        const turn = index + 1;
        if (turn === 1) publish("A");
        if (turn <= 4) sent.push(`G${turn}`); // four 34 KiB followUps, one batch each
        if (turn === 5) { publish("B"); publish("C"); skew += 60_800; } // past the steer grace
        if (turn === 6) skew += 90_800; // all due at one boundary
        if (turn === 7) skew += 90_800; // one slow turn, as long as the drain's threshold
        const code = turn <= 4 ? `return await agents.followUp({ id: "main", message: "--G${turn}--" + "x".repeat(${34 * 1024}) })` : "return 1";
        return turn <= 16 ? fauxAssistantMessage(fauxToolCall("fabric_exec", { code })) : fauxAssistantMessage(`done at turn ${turn}`);
      }));
      await session.prompt("keep working with tools");
      expect(sent).toEqual(["A", "G1", "G2", "G3", "G4", "B", "C"]);
      expect(order()).toEqual(sent);
      expect(settled).toBe(1);
    } finally { unsubscribe(); clock.mockRestore(); }
  }, 60_000);

  // Each held carrier times its own older followUps: a later receipt's backstop restarts when the
  // followUps between the two carriers drain, not only when the earlier carrier's do.
  it("restarts a later receipt's backstop when the followUps older than it drain", async () => {
    const { session, faux, missedWork } = await start(100_000, false, { persisted: true, rpc: true, config: { mesh: { followUpFlushMs: 90_000 } } });
    session.setAutoCompactionEnabled(false);
    let skew = 0, settled = 0;
    const now = Date.now.bind(Date);
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now() + skew);
    const receipts = new Map<string, string>(), sent: string[] = [];
    const publish = (label: string) => { receipts.set(missedWork(label, undefined, 0, "receipt"), label); sent.push(label); };
    const order = () => session.messages.flatMap(message => {
      const { customType, content, details } = message as { customType?: string; content?: unknown; details?: { ids?: string[] } };
      if (customType === "pi-fabric-inbox") return (details?.ids ?? []).map(id => receipts.get(id) ?? "?");
      return customType === "pi-fabric-agent-message" ? Array.from(JSON.stringify(content).matchAll(/--(G\d)--/g), ([, label]) => label!) : [];
    });
    const unsubscribe = session.subscribe(event => { if (event.type === "agent_settled") settled++; });
    try {
      faux.setResponses(Array.from({ length: 30 }, (_, index) => async () => {
        const turn = index + 1;
        if (turn === 3) publish("A");
        if (turn <= 4) sent.push(`G${turn}`); // four 34 KiB followUps, one batch each
        if (turn === 5) { publish("B"); skew += 60_800; } // past the steer grace
        if (turn === 6) skew += 90_800; // all due at one boundary: A waits for G2
        if (turn === 7) skew += 90_800; // one slow turn, as long as the drain's threshold
        const code = turn <= 4 ? `return await agents.followUp({ id: "main", message: "--G${turn}--" + "x".repeat(${34 * 1024}) })` : "return 1";
        return turn <= 16 ? fauxAssistantMessage(fauxToolCall("fabric_exec", { code })) : fauxAssistantMessage(`done at turn ${turn}`);
      }));
      await session.prompt("keep working with tools");
      expect(sent).toEqual(["G1", "G2", "A", "G3", "G4", "B"]);
      expect(order()).toEqual(sent);
      expect(settled).toBe(1);
    } finally { unsubscribe(); clock.mockRestore(); }
  }, 60_000);

  // An older agent followUp parked by a vetoed session switch flushes at no near boundary, so it
  // does not hold back a due inbox receipt for the rest of the run.
  it("does not hold a due receipt behind a followUp parked by a vetoed session switch", async () => {
    const { session, faux, missedWork, root } = await start(100_000, false, { persisted: true, rpc: true,
      config: { mesh: { followUpFlushMs: 5_000 } }, extensions: root => {
        const veto = path.join(root, "veto-busy-switch.ts");
        fs.writeFileSync(veto, `export default function(pi) { pi.on("session_before_switch", (_event, ctx) => ctx.isIdle() ? undefined : { cancel: true }); }`);
        return [veto];
      } });
    const { AgentSessionRuntime } = await import("@earendil-works/pi-coding-agent");
    const runtime = new AgentSessionRuntime(session, { cwd: root } as never, async () => { throw new Error("unexpected session replacement"); });
    let skew = 0, receipt = "", seenAt = 0, settled = 0;
    const now = Date.now.bind(Date);
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now() + skew);
    const labels = () => session.messages.flatMap(message => {
      const { customType, content, details } = message as { customType?: string; content?: unknown; details?: { ids?: string[] } };
      if (customType === "pi-fabric-inbox") return (details?.ids ?? []).map(id => id === receipt ? "B" : "?");
      return customType === "pi-fabric-agent-message" && JSON.stringify(content).includes("--parked--") ? ["G"] : [];
    });
    const unsubscribe = session.subscribe(event => { if (event.type === "agent_settled") settled++; });
    const original = session.sessionManager.getSessionId();
    try {
      faux.setResponses(Array.from({ length: 24 }, (_, index) => async () => {
        const turn = index + 1;
        if (turn === 2) {
          // The busy session vetoes the switch; the drain stays fenced until the owner's next input.
          expect((await runtime.newSession()).cancelled).toBe(true);
          receipt = missedWork("request started", undefined, 0, "receipt");
          skew += 60_800; // past the steer grace
        }
        if (turn === 3) skew += 5_300; // the receipt is due
        if (!seenAt && labels().includes("B")) seenAt = turn;
        return turn <= 12 ? fauxAssistantMessage(fauxToolCall("fabric_exec", {
          code: turn === 1 ? 'return await agents.followUp({ id: "main", message: "--parked--" })' : "return 1",
        })) : fauxAssistantMessage(`done at turn ${turn}`);
      }));
      await session.prompt("keep working with tools");
      expect(session.sessionManager.getSessionId()).toBe(original);
      expect(settled).toBe(1);
      expect(seenAt).toBe(4);
      faux.setResponses(Array.from({ length: 8 }, () => fauxAssistantMessage("resumed")));
      await session.prompt("owner resumes");
      expect(labels()).toEqual(["B", "G"]);
    } finally { unsubscribe(); clock.mockRestore(); }
  }, 60_000);

  // A sole-copy report that waited behind other work in a live Main past the horizon was dropped
  // as a stale shadow. Only a backlog from before this root began reading expires.
  it("keeps work that waited past the horizon behind other work while the Main kept reading", async () => {
    process.env.PI_FABRIC_INBOX_HORIZON_MS = "65000";
    const { session, faux, inboxMessages, missedWork } = await start(100_000, false, { persisted: true });
    const ids = () => inboxMessages().flatMap(message => (message as { details?: { ids?: string[] } }).details?.ids ?? []);
    const summaries = () => session.messages.filter(message => (message as { customType?: string }).customType === "pi-fabric-inbox-summary");
    let receipt = "";
    try {
      faux.setResponses(Array.from({ length: 16 }, (_, index) => () => {
        const turn = index + 1;
        if (turn === 1) {
          // Unranked kinds sort last: twenty ranked reports keep the receipt out of the offered window.
          missedWork("report blocked", undefined, 61_000, "blocked");
          for (let n = 0; n < 25; n++) missedWork(`report ${n}`, undefined, 61_000, "info");
          receipt = missedWork("request started", undefined, 61_000, "receipt");
        }
        // Past the horizon while the run still works: the receipt is still held back.
        if (turn === 3) { const until = Date.now() + 4_500; while (Date.now() < until) { /* busy tool work */ } }
        return turn <= 12 ? fauxAssistantMessage(fauxToolCall("fabric_exec", { code: "return 1" })) : fauxAssistantMessage(`done at turn ${turn}`);
      }));
      await session.prompt("work");
      faux.setResponses([fauxAssistantMessage("next"), fauxAssistantMessage("again")]);
      await session.prompt("next prompt");
      expect(ids()).toContain(receipt);
      expect(new Set(ids()).size).toBe(ids().length);
      expect(summaries()).toEqual([]);
    } finally { delete process.env.PI_FABRIC_INBOX_HORIZON_MS; }
  }, 60_000);

  it("redelivers a host-cancelled followUp once on the next prompt, without reload (#4313 round 2)", async () => {
    let cancelQueued: (() => void) | undefined;
    const { session, faux, inboxMessages, missedWork, meshRoot } = await start(100_000, false, {
      persisted: true,
      extensions: root => {
        const observer = path.join(root, "cancel-inbox-followup.ts");
        fs.writeFileSync(observer, `export default function(pi) {
          pi.on("turn_end", () => globalThis[Symbol.for("pi-fabric.test.cancel-inbox-followup")]?.());
        }`);
        return [observer];
      },
    });
    const cancelKey = Symbol.for("pi-fabric.test.cancel-inbox-followup");
    const globals = globalThis as Record<symbol, unknown>;
    globals[cancelKey] = () => cancelQueued?.();
    const { MeshStore } = await import("../src/mesh/store.js");
    const mesh = new MeshStore(meshRoot, 64 * 1024, 500);
    const rootId = `session:${session.sessionManager.getSessionId()}`;
    const key = "topology/inbox/" + createHash("sha256").update(rootId).digest("hex").slice(0, 32);
    const cursor = () => mesh.get(key, { fresh: true })!.value as { after: number; pending?: { ids: string[] } };
    const ids = () => inboxMessages().flatMap(message => (message as { details?: { ids?: string[] } }).details?.ids ?? []);
    const held = missedWork("held before cancellation");
    let pending = "", cancellations = 0, inferences = 0;
    try {
      faux.setResponses([() => {
        inferences++; pending = missedWork("cancel after enqueue before receipt");
        cancelQueued = () => {
          expect(session.agent.peekQueuedMessages().some(message => message.role === "custom" &&
            (message as { details?: { ids?: string[] } }).details?.ids?.includes(pending))).toBe(true);
          expect(ids()).toEqual([held]);
          cancelQueued = undefined; cancellations++;
          session.clearQueue(); session.agent.abort();
        };
        return fauxAssistantMessage("owner cancels at the turn boundary");
      }]);
      await session.prompt("enqueue then cancel");
      expect(cancellations).toBe(1);
      expect(inferences).toBe(1);
      expect(ids()).toEqual([held]);
      expect(cursor().pending?.ids).toEqual([pending]);
      const newer = missedWork("newer work must not wedge behind cancellation");
      faux.setResponses(Array.from({ length: 2 }, () => () => {
        inferences++; return fauxAssistantMessage("processed resumed work");
      }));
      await session.prompt("resume without reload");
      expect(ids()).toEqual([held, pending, newer]);
      expect(new Set(ids()).size).toBe(3);
      // Both action events join the resumed inference; priority lookahead adds no extra turn.
      expect(inferences).toBe(2);
      expect(cursor().pending).toBeUndefined();
      faux.setResponses([fauxAssistantMessage("no duplicate")]);
      await session.prompt("check once more");
      expect(ids()).toEqual([held, pending, newer]);
    } finally { delete globals[cancelKey]; mesh.closeState(); }
  }, 60_000);

  it("does not consume unsigned split carriers, then delivers the same IDs once through the extension", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(1_000, false, { warm: false });
    const identityId = `session:${session.sessionManager.getSessionId()}`;
    const { createHash } = await import("node:crypto");
    const { MeshStore } = await import("../src/mesh/store.js");
    const mesh = new MeshStore(process.env.PI_FABRIC_MESH_ROOT!, 64 * 1024, 100);
    const ids = [missedWork("sender one"), missedWork("sender two")];
    const key = "topology/inbox/" + createHash("sha256").update(identityId).digest("hex").slice(0, 32);
    const previous = mesh.get(key);
    const after = (previous?.value as { after?: number } | undefined)?.after ?? 0;
    const through = mesh.latestSequence();
    await mesh.put({ key, identity: { id: identityId, name: "main", kind: "main" }, value: {
      after, pending: { through, ids },
    } });
    for (const id of ids) await session.sendCustomMessage({
      customType: "pi-fabric-inbox", content: `recorded ${id}`, display: true, details: { ids: [id] },
    }, { triggerTurn: false });
    expect(inboxMessages()).toHaveLength(2);
    expect((mesh.get(key, { fresh: true })!.value as { after: number; pending?: { ids: string[] } })).toMatchObject({ after, pending: { ids } });
    const issuedIds = () => inboxMessages().flatMap(message => {
      const details = (message as { details?: { nonce?: string; ids?: string[] } }).details;
      return typeof details?.nonce === "string" ? details.ids ?? [] : [];
    });
    expect(issuedIds()).toEqual([]);
    // Raw native messages are not extension-issued receipts. The real runtime must
    // inject these same IDs, even when its warm run ends unsuccessfully.
    faux.setResponses([fauxAssistantMessage(fauxToolCall("fabric_exec", { code: "return 1" })),
      { ...fauxAssistantMessage("warm failed"), stopReason: "error", errorMessage: "test warm failure" }]);
    await session.prompt("warm");
    expect((mesh.get(key, { fresh: true })!.value as { pending?: unknown }).pending).toBeUndefined();
    expect(inboxMessages()).toHaveLength(3);
    expect(issuedIds()).toEqual(ids);
    expect(new Set(issuedIds()).size).toBe(ids.length);
    expect((mesh.get(key, { fresh: true })!.value as { after: number }).after).toBeGreaterThanOrEqual(through);
    faux.setResponses([fauxAssistantMessage("noted")]);
    await session.prompt("next");
    expect(inboxMessages()).toHaveLength(3);
    expect(issuedIds()).toEqual(ids);
    expect((mesh.get(key, { fresh: true })!.value as { pending?: unknown }).pending).toBeUndefined();
    faux.setResponses([fauxAssistantMessage("still noted")]);
    await session.prompt("again");
    expect(inboxMessages()).toHaveLength(3);
    expect(issuedIds()).toEqual(ids);
  }, 60_000);

  // review F3: stopping the Main must not start it again.
  it("starts no turn when an aborted run settles, and brings the event with the next turn", async () => {
    const slow = await start(10);
    const { session, faux, inboxMessages, missedWork } = slow;
    faux.setResponses([
      () => { missedWork("Waiting while you were stopped."); return fauxAssistantMessage("a long answer ".repeat(300)); },
    ]);
    const prompted = session.prompt("work");
    const deadline = Date.now() + 10_000;
    while (!session.isStreaming && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 20));
    await new Promise((resolve) => setTimeout(resolve, 200));
    await session.abort();
    await prompted.catch(() => undefined);
    await new Promise((resolve) => setTimeout(resolve, 1_500));
    expect(session.isStreaming).toBe(false);
    expect(inboxMessages()).toEqual([]);
    faux.setResponses([fauxAssistantMessage("resumed")]);
    await session.prompt("resume");
    expect(inboxMessages()).toHaveLength(1);
    expect(JSON.stringify(inboxMessages()[0])).toContain("Waiting while you were stopped.");
  }, 60_000);

  it("skips a shadow record whose steer the session recorded, and brings one whose steer it did not", async () => {
    const { session, faux, inboxMessages, missedWork } = await start();
    // The steer that carried work key "steered" reached the session, as Main's deliverAgent writes it.
    await session.sendCustomMessage({
      customType: "pi-fabric-agent-message", content: "Steered text.", display: true,
      details: { id: "m1", from: { id: "session:peer", name: "main", kind: "main" }, delivery: "followUp", triggerTurn: false, data: { key: "Steered text.", topic: "fleet.work.pi-fabric.1" } },
    }, { triggerTurn: false });
    missedWork("Steered text.");
    missedWork("Only published.");
    faux.setResponses([fauxAssistantMessage("noted")]);
    await session.prompt("next");
    expect(inboxMessages()).toHaveLength(1);
    const content = JSON.stringify(inboxMessages()[0]);
    expect(content).toContain("Only published.");
    expect(content).not.toContain("Steered text.");
  }, 60_000);

  it("starts a turn for a work event that arrived during a run, when the run settles", async () => {
    const { session, faux, inboxMessages, missedWork } = await start();
    faux.setResponses([
      () => { missedWork("Arrived while you worked."); return fauxAssistantMessage("working"); },
      fauxAssistantMessage("got it"),
    ]);
    await session.prompt("work");
    const deadline = Date.now() + 10_000;
    while ((inboxMessages().length === 0 || session.isStreaming) && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    expect(inboxMessages()).toHaveLength(1);
    expect(JSON.stringify(inboxMessages()[0])).toContain("Arrived while you worked.");
  }, 60_000);

  // smarty-dev#1595: an idle Main reads its inbox on a timer and wakes for it, with the settle's call.
  const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
  const until = async (done: () => boolean, ms = 10_000) => {
    const deadline = Date.now() + ms;
    while (!done() && Date.now() < deadline) await sleep(50);
  };

  it.each(["during-error", "after-error"] as const)("wakes once for mailbox work queued %s before automatic stream-error recovery (#4012)", async (timing) => {
    const { session, faux, inboxMessages, missedWork } = await start(1_000, true);
    session.setAutoRetryEnabled(false);
    const calls = faux.state.callCount;
    faux.setResponses([
      () => {
        if (timing === "during-error") missedWork("Follow up after stream disconnect.");
        return fauxAssistantMessage("partial answer", { stopReason: "error",
          errorMessage: "stream disconnected before completion: stream closed before response.completed" });
      },
      fauxAssistantMessage("mailbox followUp processed"),
    ]);
    await session.prompt("fail the stream");
    // During-error work may already have started its one event-driven followUp
    // when the original prompt's promise resolves. The assertions below still
    // require exactly one inbox delivery and exactly one additional model call.
    if (timing === "after-error") {
      expect(session.isStreaming).toBe(false);
      await sleep(300); // Mail arriving before the 1s retry can satisfy the continuation.
      expect(faux.state.callCount).toBe(calls + 1);
      missedWork("Follow up after stream disconnect.");
    }
    await until(() => inboxMessages().length > 0 && !session.isStreaming, 2_000);
    expect(inboxMessages()).toHaveLength(1);
    expect(faux.state.callCount).toBe(calls + 2);
    expect(JSON.stringify(session.messages.at(-1))).toContain("mailbox followUp processed");
    await sleep(300);
    expect(inboxMessages()).toHaveLength(1);
    expect(faux.state.callCount).toBe(calls + 2);
  }, 60_000);

  it("wakes an idle Main for an addressed work event with one new turn, and only once", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(1_000, true);
    faux.setResponses([fauxAssistantMessage("woken"), fauxAssistantMessage("extra")]);
    missedWork("Published from a shell while you were idle.");
    await until(() => inboxMessages().length > 0 && !session.isStreaming);
    expect(inboxMessages()).toHaveLength(1);
    expect(JSON.stringify(inboxMessages()[0])).toContain("Published from a shell while you were idle.");
    const last = session.messages.at(-1) as { role?: string; content?: unknown };
    expect(last.role).toBe("assistant");
    expect(JSON.stringify(last.content)).toContain("woken");
    // More ticks: the batch is held, so it never comes again.
    await sleep(1_000);
    expect(inboxMessages()).toHaveLength(1);
  }, 60_000);

  it("never wakes for a broadcast without `to`, or for a shadow copy whose steer the session holds", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(1_000, true);
    faux.setResponses([fauxAssistantMessage("should not run")]);
    await session.sendCustomMessage({
      customType: "pi-fabric-agent-message", content: "Steered text.", display: true,
      details: { id: "m1", from: { id: "session:peer", name: "main", kind: "main" }, delivery: "followUp", triggerTurn: false, data: { key: "Steered text.", topic: "fleet.work.pi-fabric.1" } },
    }, { triggerTurn: false });
    missedWork("Steered text.");
    missedWork("For everyone.", null);
    await sleep(1_500);
    expect(inboxMessages()).toEqual([]);
    expect(session.isStreaming).toBe(false);
  }, 60_000);

  it("does not wake while a busy Main streams: the event joins its running loop at turn end", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(40, true);
    const order: string[] = [];
    session.subscribe((event) => {
      if (event.type === "agent_settled") order.push("settled");
      if (event.type === "message_end" && (event.message as { customType?: string }).customType === "pi-fabric-inbox") order.push("inbox");
    });
    faux.setResponses([
      () => { missedWork("Arrived while you were busy."); return fauxAssistantMessage("a long answer ".repeat(60)); },
      fauxAssistantMessage("got it"),
    ]);
    await session.prompt("work");
    await until(() => inboxMessages().length > 0 && !session.isStreaming);
    expect(inboxMessages()).toHaveLength(1);
    expect(order.slice(0, 2)).toEqual(["inbox", "settled"]);
    expect(order.filter(item => item === "settled")).toHaveLength(1);
  }, 60_000);

  it("stays off after a cancelled run until the next turn starts", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(10, true);
    faux.setResponses([
      () => { missedWork("Waiting while you were stopped."); return fauxAssistantMessage("a long answer ".repeat(300)); },
    ]);
    const prompted = session.prompt("work");
    await until(() => session.isStreaming);
    await sleep(200);
    await session.abort();
    await prompted.catch(() => undefined);
    // Many idle ticks after the cancel: none wakes the Main.
    await sleep(1_500);
    expect(session.isStreaming).toBe(false);
    expect(inboxMessages()).toEqual([]);
    faux.setResponses([fauxAssistantMessage("resumed")]);
    await session.prompt("resume");
    expect(inboxMessages()).toHaveLength(1);
    // The wake is on again after that turn: a new event wakes the idle Main.
    faux.setResponses([fauxAssistantMessage("woken again")]);
    missedWork("After the resume.");
    await until(() => inboxMessages().length > 1 && !session.isStreaming);
    expect(inboxMessages()).toHaveLength(2);
  }, 60_000);

  // A prompt's preflight (#107 review F2, #111 review) is the host's to report: the timer waits
  // while ctx.isPromptPending() is true. That needs a Pi with pi#74, so its regression runs
  // through the real CLIs (the PR's held-wake driver), not this older Pi.

  // Review F3: a fresh Main that announces itself at startup and has not had a turn yet: its inbox
  // starts when it becomes available, so an event sent before the first tick still wakes it.
  it("wakes a fresh Main, with no turn yet, for an event sent before its first tick", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(1_000, true, { warm: false, wakeMs: "1500", config: { mesh: { announce: true } } });
    faux.setResponses([fauxAssistantMessage("woken fresh")]);
    missedWork("Sent right after you started.");
    await until(() => inboxMessages().length > 0 && !session.isStreaming, 15_000);
    expect(inboxMessages()).toHaveLength(1);
    expect(JSON.stringify(inboxMessages()[0])).toContain("Sent right after you started.");
  }, 60_000);

  // A passive followUp records context without inference. Its receipt prevents repeated idle
  // injection and a second copy at before_agent_start (Pi's nextTurn queue has no receipt yet).
  const occurrences = (value: unknown, needle: string) => JSON.stringify(value).split(needle).length - 1;
  const threeHours = 3 * 60 * 60_000;

  it("queues a late answer for an idle Main's next natural turn without a model turn, and brings it once (#553)", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(1_000, true);
    const calls = faux.state.callCount;
    const id = missedWork("LATE-IDLE-553 answer for Main", undefined, threeHours, "answer");
    let seen = -1;
    faux.setResponses([(context) => {
      seen = occurrences(context.messages, id);
      return fauxAssistantMessage("read the late answer");
    }, fauxAssistantMessage("unexpected extra turn")]);
    await until(() => inboxMessages().length > 0 || faux.state.callCount > calls, 5_000);
    expect(inboxMessages()).toHaveLength(1);
    // Many idle ticks after passive admission: no inference and no second copy.
    await sleep(1_500);
    expect(faux.state.callCount).toBe(calls);
    expect(session.isStreaming).toBe(false);
    expect(inboxMessages()).toHaveLength(1);
    await session.prompt("next");
    expect(faux.state.callCount).toBe(calls + 1);
    expect(seen).toBe(1);
    expect(inboxMessages()).toHaveLength(1);
    expect(JSON.stringify(inboxMessages()[0])).toContain("3 h ago) LATE-IDLE-553 answer for Main");
    await sleep(500);
    expect(faux.state.callCount).toBe(calls + 1);
    faux.setResponses([fauxAssistantMessage("again")]);
    await session.prompt("again");
    expect(inboxMessages()).toHaveLength(1);
  }, 60_000);

  it("does not chain an inference for a late answer that arrives during a run; the next turn takes it once (#553)", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(1_000, true);
    const calls = faux.state.callCount;
    let id = "";
    faux.setResponses([
      () => { id = missedWork("LATE-SETTLE-553 answer for Main", undefined, threeHours, "answer"); return fauxAssistantMessage("working"); },
      fauxAssistantMessage("unexpected chained turn"),
    ]);
    await session.prompt("work");
    expect(inboxMessages()).toHaveLength(1);
    await sleep(1_500);
    expect(faux.state.callCount).toBe(calls + 1);
    expect(session.isStreaming).toBe(false);
    expect(inboxMessages()).toHaveLength(1);
    let seen = -1;
    faux.setResponses([(context) => {
      seen = occurrences(context.messages, id);
      return fauxAssistantMessage("read it");
    }, fauxAssistantMessage("unexpected extra turn")]);
    await session.prompt("next");
    expect(faux.state.callCount).toBe(calls + 2);
    expect(seen).toBe(1);
    expect(inboxMessages()).toHaveLength(1);
    await sleep(500);
    expect(faux.state.callCount).toBe(calls + 2);
  }, 60_000);

  it("is inert on a Pi without the preflight capability: an idle Main takes the event at its next turn", async () => {
    const { session, faux, inboxMessages, missedWork } = await start(1_000, true, { optIn: false });
    faux.setResponses([fauxAssistantMessage("should not run"), fauxAssistantMessage("next turn")]);
    missedWork("Waiting for your next turn.");
    await sleep(3_000);
    expect(inboxMessages()).toEqual([]);
    expect(session.isStreaming).toBe(false);
    faux.setResponses([fauxAssistantMessage("next turn")]);
    await session.prompt("next");
    expect(inboxMessages()).toHaveLength(1);
  }, 60_000);
});

