import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { expect, it, vi } from "vitest";
import { AgentManager } from "../src/agents/manager.js";
import { ProcessTransport } from "../src/agents/transports/process-transport.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { readJsonlPage } from "../src/log-tail.js";
import { fileIdentity } from "./helpers/native-reader-file-generation.js";

const workerPath = path.resolve("dist/worker.js");

it.each(["different", "matching"])("keeps an append-only run log through worker settlement (%s canonical result)", async (canonical) => {
  // Exercise the shipped worker, not a source stub or a service/provider.
  expect(fs.existsSync(workerPath), "Build dist/worker.js before running this test").toBe(true);
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "worker-append-only-"));
  const piBinary = path.join(root, "offline-pi.mjs");
  const held = path.join(root, "held-log");
  const runRoot = path.join(root, "runs");
  const content = [{ type: "text", text: "x".repeat(8154) }];
  const toolEnd = { type: "tool_execution_end", toolCallId: "legacy", toolName: "bash", result: { content } };
  const messageEnd = { type: "message_end", message: { role: "toolResult", toolCallId: "legacy", toolName: "bash",
    content: canonical === "matching" ? content : [{ type: "text", text: `${content[0]!.text.slice(0, -1)}y` }] } };
  const prefix = Buffer.from(`${JSON.stringify(toolEnd)}\n${JSON.stringify(messageEnd)}\n`);
  const activeContent = [{ type: "text", text: "z".repeat(16 * 1024) }];
  const snapshot = path.join(root, "before-child-close.jsonl");
  fs.writeFileSync(piBinary, `const content = ${JSON.stringify(activeContent)};\nconst snapshot = ${JSON.stringify(snapshot)};\n` + String.raw`
import fs from "node:fs";
import path from "node:path";
import readline from "node:readline";
const emit = (event) => process.stdout.write(JSON.stringify(event) + "\n");
const model = { provider: "offline", id: "append-only" };
let thinkingLevel = "off";
const rpc = readline.createInterface({ input: process.stdin });
rpc.on("line", (line) => {
  const frame = JSON.parse(line);
  const reply = (data) => emit({ type: "response", id: frame.id, command: frame.type, success: true, data });
  if (frame.type === "get_state") reply({ model, thinkingLevel, isStreaming: false, isCompacting: false });
  else if (frame.type === "set_model") reply(model);
  else if (frame.type === "set_thinking_level") { thinkingLevel = frame.level; reply(); }
  else if (frame.type === "prompt") {
    const tool = { toolCallId: "active", toolName: "bash" };
    emit({ type: "agent_start" });
    emit({ type: "tool_execution_start", ...tool, args: {} });
    emit({ type: "tool_execution_end", ...tool, result: { content, terminate: true }, isError: false });
    emit({ type: "message_end", message: { role: "toolResult", ...tool, content, isError: false, timestamp: 1 } });
    emit({ type: "message_end", message: { role: "assistant", provider: model.provider, model: model.id,
      content: [{ type: "text", text: "offline completion" }], stopReason: "stop", usage: { input: 1, output: 1 } } });
    emit({ type: "agent_end" });
    emit({ type: "agent_settled" });
  }
});
// The worker closes stdin after processing settlement; it cannot publish the
// terminal result until this process closes. Capture the persisted bytes here.
process.stdin.on("end", () => {
  fs.copyFileSync(path.join(process.env.PI_FABRIC_AGENT_RUN_DIR, "events.jsonl"), snapshot);
});
`);

  const manager = new AgentManager(root, { ...DEFAULT_FABRIC_CONFIG.agents, timeoutMs: 8_000, retainRuns: true }, {
    workerPath, piBinary, runRoot,
  });
  const launch = ProcessTransport.prototype.launch;
  let cursor: ReturnType<typeof readJsonlPage> | undefined;
  let transportId: string | undefined;
  const seed = vi.spyOn(ProcessTransport.prototype, "launch").mockImplementation(async function (this: ProcessTransport, request) {
    const logFile = path.join(runRoot, request.id, "events.jsonl");
    // Model persisted full results from before live result projection. Those
    // bytes must not be rewritten regardless of what today's Pi emits.
    fs.writeFileSync(logFile, prefix);
    fs.linkSync(logFile, held);
    cursor = readJsonlPage(logFile, 1);
    const transport = await launch.call(this, request);
    transportId = transport.sessionId;
    return transport;
  });
  try {
    const result = await manager.run({ task: "offline append-only regression", model: "offline/append-only", thinking: "off", transport: "process" });
    expect(result, result.error).toMatchObject({ status: "completed", exitCode: 0, text: "offline completion" });
    const file = path.join(runRoot, result.id, "events.jsonl");
    const after = fs.readFileSync(file);
    const heldBytes = fs.readFileSync(held);
    const beforeClose = fs.readFileSync(snapshot);
    expect(beforeClose.subarray(0, prefix.length).equals(prefix)).toBe(true);
    expect(beforeClose.length).toBeGreaterThan(prefix.length + 16 * 1024);
    const receipt = {
      preCloseBytes: beforeClose.length, heldBytes: heldBytes.length, canonicalBytes: after.length,
      heldInode: fileIdentity(held), canonicalInode: fileIdentity(file),
      exactPrefix: after.subarray(0, beforeClose.length).equals(beforeClose),
    };
    expect(receipt, JSON.stringify(receipt)).toMatchObject({ canonicalInode: receipt.heldInode, exactPrefix: true });
    expect(after.equals(heldBytes)).toBe(true);
    expect(fs.existsSync(`${file}.original`)).toBe(false);

    const suffix = after.subarray(prefix.length).toString("utf8");
    expect(suffix.endsWith("\n")).toBe(true);
    const appended = suffix.trimEnd().split("\n").map((line) => JSON.parse(line));
    expect(appended.filter(event => event.type === "tool_execution_end")).toEqual([
      { type: "tool_execution_end", toolCallId: "active", toolName: "bash", isError: false },
      { type: "tool_execution_end", toolCallId: "active", toolName: "bash", isError: false, result: { content: activeContent } },
    ]);
    expect(appended.filter(event => event.type === "message_end" && event.message?.role === "toolResult")).toHaveLength(0);
    expect(appended.filter(event => event.type === "run.native_exit")).toEqual([
      expect.objectContaining({ id: result.id, scope: "primary", pid: Number(transportId), code: 0, signal: null }),
    ]);
    const diagnostic = appended.find(event => event.type === "run.native_exit");
    expect(after.subarray(beforeClose.length).toString("utf8")).toBe(`${JSON.stringify(diagnostic)}\n`);
    expect(Number.isSafeInteger(diagnostic.pid) && diagnostic.pid > 1).toBe(true);
    expect(diagnostic.ts).toBe(diagnostic.exitedAt);
    if ("processStartTime" in diagnostic) expect(diagnostic.processStartTime).toMatch(/^\d+$/);
    expect(Object.keys(diagnostic).sort()).toEqual([
      "type", "ts", "id", "scope", "pid", "code", "signal", "exitedAt", "cgroup",
      ...("processStartTime" in diagnostic ? ["processStartTime"] : []),
    ].sort());
    expect(diagnostic.cgroup).toEqual(diagnostic.cgroup.state === "observed" ? {
      state: "observed", source: "procfs", observedAt: expect.any(Number), membership: expect.any(String),
    } : { state: expect.stringMatching(/^(unavailable|unsupported)$/), reason: expect.any(String) });

    expect(cursor).toMatchObject({ before: expect.any(Number), generation: receipt.heldInode });
    const older = manager.readLog(result.id, { lines: 1, before: cursor!.before!, beforeGeneration: receipt.heldInode });
    expect(older.generation).toBe(receipt.heldInode);
    expect(older.events.map(line => line.parsed)).toEqual([toolEnd]);
  } finally {
    seed.mockRestore();
    try { await manager.close(); } finally { fs.rmSync(root, { recursive: true, force: true }); }
  }
});
