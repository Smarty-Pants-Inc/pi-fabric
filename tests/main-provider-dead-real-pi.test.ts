import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import { RpcClient } from "@earendil-works/pi-coding-agent";
import { describe, expect, it } from "vitest";
import { MeshStore } from "../src/mesh/store.js";
import { createKeptTraceDirectory } from "./helpers/crash-evidence.js";

// smarty-dev#8742 / PR #841: the real path. A real Pi process in RPC mode loads the BUILT Fabric
// (dist/index.js) and talks to a local stub anthropic-messages provider; no mocks of Pi or Fabric.
// Gated: run `bun run build`, then FABRIC_8742_REAL_PI=1 bunx vitest run <this file>. CI's Linux job
// runs it after its build step (.github/workflows/test.yml, "Real Pi provider-dead path").
type RpcEvent = Record<string, any>;
const repo = fileURLToPath(new URL("../", import.meta.url));
const entry = path.join(repo, "dist/index.js");
const cli = process.env.FABRIC_8742_PI_CLI ?? path.join(repo, "node_modules/@earendil-works/pi-coding-agent/dist/cli.js");
const noRetryFixture = path.join(repo, "tests/fixtures/main-provider-no-retry-14952.ts");
// A provider that echoes prompt or secret content in its error body (security review P1).
const SECRET = "SECRET-sk-ant-8742 echoed prompt hunter2";
const POISON = "SIGNED-BLOCK";

type Mode = "non-retryable" | "unclassified" | "retryable" | "refusal" | "pi-no-retry";

const run = async (mode: Mode) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), `fabric-8742-${mode}-`));
  const agentDir = path.join(root, "agent"), project = path.join(root, "project"), meshRoot = path.join(root, "mesh");
  for (const dir of [agentDir, project]) fs.mkdirSync(dir, { recursive: true });
  const requests: Array<{ who: "main" | "summarizer"; poisoned: boolean; status: number }> = [];
  const refusalIds: string[] = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", chunk => { body += chunk; });
    req.on("end", () => {
      const summarizer = body.includes("context summarization assistant");
      const poisoned = !summarizer && body.includes(POISON);
      const status = !poisoned || mode === "unclassified" || mode === "refusal" ? 200
        : mode === "retryable" || mode === "pi-no-retry" ? 503 : 409;
      requests.push({ who: summarizer ? "summarizer" : "main", poisoned, status });
      if (poisoned && mode === "unclassified") {
        // A native SSE error with no HTTP error status, structured body, or recognised transport fault.
        res.writeHead(200, { "content-type": "text/event-stream" });
        res.end("event: error\ndata: Unstructured interruption\n\n");
        return;
      }
      if (poisoned && mode === "refusal") {
        const responseId = `refusal-${randomUUID()}`;
        refusalIds.push(responseId);
        res.writeHead(200, { "content-type": "text/event-stream" });
        const ev = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
        ev("message_start", { message: { id: responseId, type: "message", role: "assistant", model: "stub-model", content: [], stop_reason: null, usage: { input_tokens: 10, output_tokens: 2 } } });
        ev("content_block_start", { index: 0, content_block: { type: "text", text: "" } });
        ev("content_block_delta", { index: 0, delta: { type: "text_delta", text: "Partial response before refusal." } });
        ev("content_block_stop", { index: 0 });
        ev("message_delta", { delta: { stop_reason: "refusal", stop_details: { explanation: `private refusal detail ${SECRET}` } }, usage: { output_tokens: 2 } });
        ev("message_stop", {});
        res.end();
        return;
      }
      if (poisoned && (mode === "retryable" || mode === "pi-no-retry")) {
        // Both paths get a transient 503; the test hook adds Pi's explicit veto only in pi-no-retry mode.
        const marker = mode === "pi-no-retry" ? " PI_NO_RETRY_14952" : "";
        res.writeHead(503, { "content-type": "application/json", "x-should-retry": "false" });
        res.end(JSON.stringify({ type: "error", error: { type: "api_error", message: `upstream echoed: ${SECRET}${marker}` } }));
        return;
      }
      if (poisoned) {
        res.writeHead(409, { "content-type": "application/json", "x-should-retry": "false" });
        res.end(JSON.stringify({ type: "error", error: { type: "invalid_request_error", message: `compaction_affinity_missing: ${SECRET}` } }));
        return;
      }
      res.writeHead(200, { "content-type": "text/event-stream" });
      const ev = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
      ev("message_start", { message: { id: `msg_${randomUUID()}`, type: "message", role: "assistant", model: "stub-model", content: [], stop_reason: null, usage: { input_tokens: 10, output_tokens: 1 } } });
      ev("content_block_start", { index: 0, content_block: { type: "text", text: "" } });
      ev("content_block_delta", { index: 0, delta: { type: "text_delta", text: summarizer ? "## Goal\nSeeded turns." : `ack ${"lorem ipsum ".repeat(120)}` } });
      ev("content_block_stop", { index: 0 });
      ev("message_delta", { delta: { stop_reason: "end_turn" }, usage: { output_tokens: 50 } });
      ev("message_stop", {});
      res.end();
    });
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const port = (server.address() as { port: number }).port;
  fs.writeFileSync(path.join(agentDir, "models.json"), JSON.stringify({ providers: { stub: {
    baseUrl: `http://127.0.0.1:${port}`, api: "anthropic-messages", apiKey: "stub-key",
    models: [{ id: "stub-model", name: "Stub", contextWindow: 200000, maxTokens: 4096, reasoning: false, input: ["text"] }] } } }));
  fs.writeFileSync(path.join(agentDir, "settings.json"), JSON.stringify({ retry: { enabled: false }, compaction: { enabled: true, keepRecentTokens: 200 } }));
  fs.writeFileSync(path.join(agentDir, "fabric.json"), JSON.stringify({
    executor: { kernel: "typescript" }, fullCodeMode: false, mesh: { enabled: true, announce: true },
    mcp: { enabled: false }, jev: { enabled: false }, memory: { enabled: false },
    compaction: { engine: "pi" }, entropy: { compile: false }, speculation: { enabled: false },
  }));
  // The test host may itself run inside Pi/Fabric: never let its session or Fabric env leak in.
  const saved = Object.entries(process.env).filter(([key]) => /^PI_(SESSION|MODEL|PROVIDER|REASONING|FABRIC_)/.test(key));
  for (const [key] of saved) delete process.env[key];
  const client = new RpcClient({ cliPath: cli, cwd: project, provider: "stub", model: "stub-model",
    env: { PI_CODING_AGENT_DIR: agentDir, PI_FABRIC_AGENT_DIR: path.join(root, "exports"), PI_FABRIC_MESH_ROOT: meshRoot,
      PI_FABRIC_PROJECT_ROOT: project, PI_FABRIC_RUN_ROOT: path.join(root, "runs"), HERDR_PANE_ID: "", HERDR_SOCKET_PATH: "", PI_OFFLINE: "1" },
    args: ["--no-extensions", "--no-skills", "--no-prompt-templates", "--no-themes", "--no-context-files", "--approve",
      "--no-builtin-tools", "--thinking", "off", "--session-dir", createKeptTraceDirectory(`fabric-8742-${mode}`),
      ...(mode === "pi-no-retry" ? ["-e", noRetryFixture] : []), "-e", entry] });
  const events: RpcEvent[] = [];
  client.onEvent(event => { events.push(event as RpcEvent); });
  const notices = () => events.filter(e => e.type === "extension_ui_request" && e.method === "notify").map(e => String(e.message));
  const settles = () => events.filter(e => e.type === "agent_settled").length;
  const wait = async (check: () => boolean, label: string, timeout = 60_000) => {
    const deadline = Date.now() + timeout;
    while (!check()) {
      if (Date.now() > deadline) throw new Error(`${mode}: timed out waiting for ${label}; notices ${JSON.stringify(notices())}`);
      await new Promise(resolve => setTimeout(resolve, 25));
    }
  };
  const prompt = async (message: string) => {
    const before = settles();
    await client.prompt(message);
    await wait(() => settles() > before, `settle after "${message}"`);
  };
  try {
    await client.start();
    for (const seed of ["seed one", "seed two"]) await prompt(seed);
    // The retryable path never alarms provider-dead; it ends in #4012's one BLOCKED report.
    const dead = mode === "retryable" ? /^BLOCKED: provider error/ : /^provider-dead/;
    // Pi now records a definitive retry veto for some errors. Legacy hosts
    // without that decision must still exercise Fabric's alarm policy.
    let nativeVeto = false;
    if (mode === "pi-no-retry") {
      await prompt(`${POISON}: transient provider error with Pi's no-retry decision`);
    } else if (mode === "refusal") {
      for (let attempt = 0; attempt < 3; attempt++) {
        await prompt(`${POISON}: partial output followed by refusal (attempt ${attempt + 1})`);
        await wait(() => notices().filter(n => n === "The model declined this request. Resending the same context will likely be declined again.").length >= attempt + 1,
          `model-refusal notice ${attempt + 1}`);
      }
    } else {
      for (let attempt = 0; attempt < 4 && !notices().some(n => dead.test(n)); attempt++) {
        await prompt(`${POISON}: continue the task (attempt ${attempt + 1})`);
        if (attempt === 0 && mode !== "retryable") {
          const last = (await client.getMessages()).at(-1);
          if (last?.role === "assistant" && (last as { recovery?: { retryable?: boolean } }).recovery?.retryable === false) {
            expect(last.errorMessage).toBe(mode === "non-retryable" ? "Anthropic API error (409)" : "Anthropic API error");
            nativeVeto = true;
            break;
          }
        }
        // Let Fabric's idle-boundary recovery (compaction, one attempt, #4012's one retry) finish.
        await wait(() => notices().some(n => dead.test(n)) || events.at(-1)?.type === "agent_settled", "recovery to settle", 30_000)
          .then(() => new Promise(resolve => setTimeout(resolve, 1_500)));
      }
      if (!nativeVeto) await wait(() => notices().some(n => dead.test(n)), "the provider-dead or BLOCKED notice");
    }
    const mainRequests = requests.filter(r => r.who === "main").length;
    await new Promise(resolve => setTimeout(resolve, 2_000));        // no silent retry loop follows the alarm
    const state = await client.getState();
    const mesh = new MeshStore(meshRoot, 256 * 1024, 1000);
    const read = (topic: string) => mesh.read({ topic, after: 0, limit: 200 });
    // Mesh delivery is best-effort background work; give it a moment.
    if (!nativeVeto && mode !== "retryable" && mode !== "refusal" && mode !== "pi-no-retry") await wait(() => read("ops.owner").some(e => e.kind === "fabric.main.provider-dead"), "the ops.owner alarm", 15_000);
    const meshFiles = (dir: string): string[] => fs.readdirSync(dir, { withFileTypes: true })
      .flatMap(d => d.isDirectory() ? meshFiles(path.join(dir, d.name)) : [path.join(dir, d.name)]);
    const sessionFile = (state as { sessionFile?: string }).sessionFile;
    return {
      requests, nativeVeto, notices: notices(), mainRequests, mainRequestsAfter: requests.filter(r => r.who === "main").length,
      opsOwner: read("ops.owner"), mainWake: read("fabric.main.wake"),
      meshLeaks: meshFiles(meshRoot).filter(file => fs.readFileSync(file).includes(SECRET)),
      sessionHasSecret: sessionFile !== undefined && fs.existsSync(sessionFile) && fs.readFileSync(sessionFile, "utf8").includes(SECRET),
      sessionText: sessionFile !== undefined && fs.existsSync(sessionFile) ? fs.readFileSync(sessionFile, "utf8") : "",
      refusalIds,
      stderr: client.getStderr(),
    };
  } finally {
    for (const [key, value] of saved) process.env[key] = value;
    await client.abort().catch(() => undefined);
    await client.stop().catch(() => undefined);
    await new Promise(resolve => server.close(resolve));
    fs.rmSync(root, { recursive: true, force: true });
  }
};

// The flag is not PI_FABRIC_-prefixed: vitest.config.ts strips that fleet namespace from workers.
describe.runIf(process.env.FABRIC_8742_REAL_PI === "1")("real Pi + stub provider: provider-dead Main (smarty-dev#8742, PR #841)", () => {
  const assertVeto = (result: Awaited<ReturnType<typeof run>>) => {
    expect(result.requests.filter(r => r.who === "main" && r.poisoned)).toHaveLength(1);
    expect(result.mainRequestsAfter).toBe(result.mainRequests);
    expect(result.requests.filter(r => r.who === "summarizer")).toHaveLength(0);
    expect(result.notices.some(n => /^(provider-dead|BLOCKED:|Provider rejected)/.test(n))).toBe(false);
    expect(result.opsOwner.some(e => e.kind === "fabric.main.provider-dead")).toBe(false);
    expect(result.mainWake.some(e => e.kind === "fabric.main.provider-dead")).toBe(false);
    expect(result.sessionHasSecret).toBe(false);
    expect(JSON.stringify([result.notices, result.opsOwner, result.mainWake])).not.toContain(SECRET);
    expect(result.meshLeaks).toEqual([]);
  };

  it("respects Pi's 409 veto or runs one legacy compaction recovery without leaking provider text", async () => {
    const result = await run("non-retryable");
    if (result.nativeVeto) return assertVeto(result);
    expect(result.notices).toContain("Provider rejected Main's request as non-retryable (409 invalid_request_error: compaction_affinity_missing); compacting once to recover");
    expect(result.notices.filter(n => n.startsWith("provider-dead"))).toEqual([
      expect.stringMatching(/^provider-dead \(non-retryable: 409 invalid_request_error: compaction_affinity_missing\): (the one retry after compaction failed again|the recovery compaction failed)\. The provider's error text is in the session log\./),
    ]);
    expect(result.requests.filter(r => r.who === "summarizer").length).toBeGreaterThan(0);   // Pi's real compaction ran
    expect(result.mainRequestsAfter).toBe(result.mainRequests);
    const alarm = result.opsOwner.find(e => e.kind === "fabric.main.provider-dead")!;
    expect(alarm.data).toMatchObject({ kind: "non-retryable", status: 409, type: "invalid_request_error", code: "compaction_affinity_missing",
      error: "409 invalid_request_error: compaction_affinity_missing" });
    expect(result.mainWake.map(e => e.kind)).toContain("fabric.main.provider-dead");
    // Untrusted provider text: in the local session log only, never in notices, alarms or any mesh file.
    expect(result.sessionHasSecret).toBe(true);
    expect(JSON.stringify([result.notices, result.opsOwner, result.mainWake])).not.toContain(SECRET);
    expect(result.meshLeaks).toEqual([]);
  }, 150_000);

  it("Anthropic refusal after partial output: keeps diagnostics in the session trace without retrying or alarming", async () => {
    const result = await run("refusal");
    const refusalNotice = "The model declined this request. Resending the same context will likely be declined again.";
    expect(result.notices.filter(n => n === refusalNotice), JSON.stringify({ notices: result.notices, requests: result.requests, refusalIds: result.refusalIds, sessionText: result.sessionText })).toHaveLength(3);
    expect(result.notices.some(n => n.startsWith("provider-dead") || n.startsWith("Provider rejected"))).toBe(false);
    expect(result.requests.filter(r => r.who === "main" && r.poisoned)).toHaveLength(3);
    expect(result.mainRequestsAfter).toBe(result.mainRequests);
    expect(result.opsOwner.some(e => e.kind === "fabric.main.provider-dead")).toBe(false);
    expect(result.mainWake.some(e => e.kind === "fabric.main.provider-dead")).toBe(false);
    expect(result.sessionHasSecret).toBe(true);
    expect(result.sessionText).toContain("Partial response before refusal.");
    expect(result.sessionText).toContain('"stopReason":"error"');
    expect(result.sessionText).toContain('"rawStopReason":"refusal"');
    expect(result.sessionText).toContain('"type":"fabric_model_refusal"');
    // Pi preserves provider refusal details locally when they are available.
    const refusals = result.sessionText.trim().split("\n").map(line => JSON.parse(line).message)
      .filter(message => message?.rawStopReason === "refusal");
    expect(refusals).toHaveLength(3);
    for (const message of refusals) {
      const diagnostic = message.diagnostics.find((item: { type: string }) => item.type === "fabric_model_refusal").details;
      if (message.stopDetailsState === "retained") {
        expect(diagnostic.stopDetailsState).toBe("retained");
        expect(diagnostic.rawStopDetails).toBe(message.rawStopDetails);
        expect(diagnostic.rawStopDetails).toContain(SECRET);
      } else {
        expect(diagnostic.stopDetailsState).toBe("unavailable");
        expect(diagnostic).not.toHaveProperty("rawStopDetails");
        expect(message).not.toHaveProperty("rawStopDetails");
      }
    }
    expect(result.refusalIds.every(id => result.sessionText.includes(id))).toBe(true);
    expect(JSON.stringify([result.notices, result.opsOwner, result.mainWake])).not.toContain(SECRET);
    expect(result.meshLeaks).toEqual([]);
  }, 150_000);

  it("respects a native SSE veto or alarms after three legacy unclassified failures", async () => {
    const result = await run("unclassified");
    if (result.nativeVeto) return assertVeto(result);
    expect(result.notices.filter(n => n.startsWith("provider-dead"))).toEqual([
      expect.stringMatching(/^provider-dead \(unclassified\): 3 provider failures in a row without an HTTP status or error body\./),
    ]);
    expect(result.notices.some(n => n.startsWith("Provider rejected"))).toBe(false);          // never a compaction recovery
    expect(result.requests.filter(r => r.who === "main" && r.poisoned).length).toBeGreaterThanOrEqual(3);
    expect(result.mainRequestsAfter).toBe(result.mainRequests);
    expect(result.opsOwner.find(e => e.kind === "fabric.main.provider-dead")!.data)
      .toMatchObject({ kind: "unclassified", cause: "unclassified-repeated", error: "unclassified", failures: 3 });
    expect(result.meshLeaks).toEqual([]);
  }, 150_000);

  it("Pi retryable=false on a transient 503: Main does not compact or continue", async () => {
    const result = await run("pi-no-retry");
    expect(result.requests.filter(r => r.who === "main" && r.poisoned)).toHaveLength(1);
    expect(result.mainRequestsAfter).toBe(result.mainRequests);
    expect(result.requests.filter(r => r.who === "summarizer")).toHaveLength(0);
    expect(result.notices.some(n => n.startsWith("provider-dead") || n.startsWith("BLOCKED:") || n.startsWith("Provider rejected"))).toBe(false);
    expect(result.opsOwner.some(e => e.kind === "fabric.main.provider-dead")).toBe(false);
    expect(result.mainWake.some(e => e.kind === "fabric.main.provider-dead")).toBe(false);
  }, 150_000);

  it("retryable 503 echoing a secret: one retry, then a BLOCKED report with only the status and error type", async () => {
    const result = await run("retryable");
    const redacted = result.sessionText.includes('"errorMessage":"Anthropic API error (503)"');
    expect(result.notices.filter(n => n.startsWith("BLOCKED: provider error"))).toEqual([
      redacted ? "BLOCKED: provider error: 503" : "BLOCKED: provider error: 503 api_error",
    ]);
    expect(result.notices.some(n => n.startsWith("provider-dead") || n.startsWith("Provider rejected"))).toBe(false);
    expect(result.requests.filter(r => r.who === "main" && r.poisoned).length).toBeGreaterThanOrEqual(2);   // the failure and #4012's retry
    expect(result.mainRequestsAfter).toBe(result.mainRequests);
    expect(result.opsOwner.some(e => e.kind === "fabric.main.provider-dead")).toBe(false);
    // The new transport strips the provider body before it reaches the session.
    expect(result.sessionHasSecret).toBe(!redacted);
    expect(JSON.stringify(result.notices)).not.toContain(SECRET);
    expect(result.meshLeaks).toEqual([]);
  }, 150_000);
});
