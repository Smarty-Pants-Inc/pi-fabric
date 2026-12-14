// test-reason: a long-lived Main can outlive its loaded Fabric release directory; only a real
// AgentManager -> ProcessTransport -> spawned worker run proves the replacement worker and the
// captured stderr of a worker that dies before writing any status record.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AgentManager } from "../src/agents/manager.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { WORKER_PROTOCOL_VERSION } from "../src/agents/worker-protocol.js";
import { getAgentRunner, registerAgentRunner } from "../src/agents/runner-registry.js";
import { WORKER_STDERR_MAX_BYTES } from "../src/agents/worker-stderr.js";

const roots: string[] = [];
const managers: AgentManager[] = [];
const cleanups: Array<() => void> = [];
afterEach(async () => {
  await Promise.all(managers.splice(0).map(manager => manager.close()));
  for (const cleanup of cleanups.splice(0)) cleanup();
  vi.unstubAllEnvs();
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});

const completingWorker = `import fs from "node:fs";
const args = new Map();
for (let i = 2; i < process.argv.length; i += 2) args.set(process.argv[i].slice(2), process.argv[i + 1]);
const now = Date.now();
fs.writeFileSync(args.get("status-file"), JSON.stringify({
  id: args.get("id"), name: args.get("name"), task: "probe", status: "completed", runner: "pi", transport: "process",
  cwd: args.get("cwd"), startedAt: now, updatedAt: now, finishedAt: now, turns: 1, toolCalls: 0,
  text: JSON.stringify({ worker: import.meta.url, extension: args.get("fabric-extension"), release: args.get("fabric-release"), argv: process.argv.slice(2) }),
  usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 }, exitCode: 0
}));`;

const fixture = (runner?: string) => {
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "fabric-release-fallback-")));
  roots.push(root);
  const cwd = path.join(root, "cwd"); fs.mkdirSync(cwd);
  const profile = path.join(root, "profile"); fs.mkdirSync(profile);
  vi.stubEnv("PI_CODING_AGENT_DIR", profile);
  const release = (name: string, worker = completingWorker) => {
    const directory = path.join(root, "releases", name);
    fs.mkdirSync(path.join(directory, "dist"), { recursive: true });
    fs.writeFileSync(path.join(directory, "package.json"), JSON.stringify({ name: "pi-fabric", type: "module" }));
    fs.writeFileSync(path.join(directory, "dist/worker.js"), worker);
    fs.writeFileSync(path.join(directory, "dist/index.js"), "export {};\n");
    fs.writeFileSync(path.join(directory, "dist/worker-protocol.json"), JSON.stringify({ version: WORKER_PROTOCOL_VERSION }));
    return directory;
  };
  const select = (directory: string) =>
    fs.writeFileSync(path.join(profile, "settings.json"), JSON.stringify({ packages: [{ source: directory }] }));
  const runRoot = path.join(root, "runs");
  // The Main loaded this release; its directory is removed later while the Main stays up.
  const loaded = release("loaded");
  select(loaded);
  const manager = new AgentManager(cwd, { ...DEFAULT_FABRIC_CONFIG.agents, budgetUsd: 0, deniedModels: [], maxConcurrent: 1, timeoutMs: 8_000, ...(runner ? { runner } : {}) }, {
    workerPath: path.join(loaded, "dist/worker.js"), fabricExtensionPath: path.join(loaded, "dist/index.js"),
    fullCodeMode: true, runRoot,
  });
  managers.push(manager);
  return { root, loaded, release, select, manager, runRoot };
};

const runEvents = (runRoot: string, id: string): Array<Record<string, unknown>> =>
  fs.readFileSync(path.join(runRoot, id, "events.jsonl"), "utf8").split("\n").filter(Boolean).map(line => JSON.parse(line));

describe("process worker when the loaded Fabric release was removed from disk", () => {
  it("runs the active release's worker and records the fallback in the run log", async () => {
    const f = fixture();
    const active = f.release("active");
    f.select(active);
    fs.rmSync(f.loaded, { recursive: true, force: true });
    const handle = await f.manager.spawn({ task: "probe", transport: "process" });
    const result = await f.manager.wait(handle.id);
    expect(result.status, result.error).toBe("completed");
    expect(result.fabricRelease).toBe(active);
    expect(JSON.parse(result.text)).toMatchObject({
      worker: pathToFileURL(path.join(active, "dist/worker.js")).href, release: active,
    });
    expect(runEvents(f.runRoot, handle.id)).toContainEqual(expect.objectContaining({
      type: "worker.release_fallback",
      from: path.join(f.loaded, "dist/worker.js"),
      to: path.join(active, "dist/worker.js"),
    }));
  });

  it("moves the removed release's own Fabric extension to the active release in the child argv", async () => {
    const f = fixture();
    const active = f.release("active");
    f.select(active);
    fs.rmSync(f.loaded, { recursive: true, force: true });
    const handle = await f.manager.spawn({ task: "probe", transport: "process" });
    const result = await f.manager.wait(handle.id);
    expect(result.status, result.error).toBe("completed");
    const probe = JSON.parse(result.text) as { argv: string[] };
    // A full-code child loads the active release's Fabric extension, never the deleted one.
    expect(probe).toMatchObject({
      worker: pathToFileURL(path.join(active, "dist/worker.js")).href,
      extension: path.join(active, "dist/index.js"), release: active,
    });
    expect(probe.argv[probe.argv.indexOf("--fabric-extension") + 1]).toBe(path.join(active, "dist/index.js"));
    expect(probe.argv.filter(argument => argument.includes(f.loaded))).toEqual([]);
  });

  it("without a usable active release fails naming the missing worker path", async () => {
    const f = fixture();
    fs.rmSync(f.loaded, { recursive: true, force: true }); // the profile still points at the removed release
    await expect(f.manager.spawn({ task: "probe", transport: "process" }))
      .rejects.toThrow(`Fabric worker ${path.join(f.loaded, "dist/worker.js")} no longer exists`);
  });

  it("keeps the stderr of a worker that dies before writing a status record", async () => {
    const f = fixture();
    // The active release's worker fails to load a module, as a half-removed release does.
    const broken = f.release("broken", 'import "./missing-chunk.js";\n');
    f.select(broken);
    const handle = await f.manager.spawn({ task: "probe", transport: "process" });
    const result = await f.manager.wait(handle.id);
    expect(result.status).toBe("failed");
    expect(result.error).toContain("Agent transport exited without a result");
    expect(result.error).toMatch(/worker stderr: [\s\S]*missing-chunk\.js/);
    const captured = fs.readFileSync(path.join(f.runRoot, handle.id, "worker-stderr.log"), "utf8");
    expect(captured).toMatch(/ERR_MODULE_NOT_FOUND|Cannot find module/);
  });

  it("repoints only the removed release's own extension, keeping an unrelated hook", async () => {
    let hook = "";
    cleanups.push(registerAgentRunner({
      id: "hooked-fabric", kind: "worker", label: "Hooked Fabric", capabilities: { ...getAgentRunner("pi")!.capabilities, modelDiscovery: false },
      launch: context => {
        const workerArguments = [...context.fabricWorker.workerArguments];
        workerArguments[workerArguments.indexOf("--fabric-extension") + 1] = hook; // a caller hook, not a Fabric generation
        return { workerPath: context.fabricWorker.workerPath, workerArguments };
      },
    }));
    const f = fixture("hooked-fabric");
    hook = path.join(f.root, "hooks", "hook.js");
    fs.mkdirSync(path.dirname(hook));
    fs.writeFileSync(hook, "export {};\n");
    const active = f.release("active");
    f.select(active);
    fs.rmSync(f.loaded, { recursive: true, force: true });
    const handle = await f.manager.spawn({ task: "probe", transport: "process" });
    const result = await f.manager.wait(handle.id);
    expect(result.status, result.error).toBe("completed");
    expect(JSON.parse(result.text)).toMatchObject({
      worker: pathToFileURL(path.join(active, "dist/worker.js")).href, extension: hook, release: active,
    });
  });

  it("never replaces a missing custom runner worker that only looks like a Fabric worker", async () => {
    let missing = "";
    cleanups.push(registerAgentRunner({
      id: "missing-build", kind: "worker", label: "Missing build", capabilities: { ...getAgentRunner("pi")!.capabilities, modelDiscovery: false },
      launch: context => ({ workerPath: missing, workerArguments: [...context.fabricWorker.workerArguments] }),
    }));
    const f = fixture("missing-build");
    // The runner's own build output is absent; the installed Fabric release is complete and active.
    missing = path.join(f.root, "custom-runner", "dist", "worker.js");
    await expect(f.manager.spawn({ task: "probe", transport: "process" }))
      .rejects.toThrow(`Agent worker ${missing} does not exist`);
  });

  it("bounds the run's captured stderr across retries for a worker that never limits itself", async () => {
    const f = fixture();
    const attempts = path.join(f.root, "attempts");
    // No Fabric code runs: each attempt writes 40 KiB straight to fd 2 and exits without a status record.
    const noisy = f.release("noisy", `import fs from "node:fs";
fs.appendFileSync(${JSON.stringify(attempts)}, "x\\n");
const attempt = fs.readFileSync(${JSON.stringify(attempts)}, "utf8").split("\\n").filter(Boolean).length;
fs.writeSync(2, Buffer.alloc(40 * 1024, String(attempt)));
process.exit(1);
`);
    f.select(noisy);
    const handle = await f.manager.spawn({ task: "probe", transport: "process" });
    const result = await f.manager.wait(handle.id);
    expect(result.status).toBe("failed");
    expect(result.error).toContain("Agent transport exited without a result");
    // The startup attempt and two retries all ran against the same run directory.
    expect(fs.readFileSync(attempts, "utf8")).toBe("x\nx\nx\n");
    const captured = fs.readFileSync(path.join(f.runRoot, handle.id, "worker-stderr.log"), "utf8");
    expect(captured.length).toBeLessThanOrEqual(WORKER_STDERR_MAX_BYTES);
    const written = (digit: string) => captured.split(digit).length - 1;
    expect(written("1")).toBe(40 * 1024); // the startup attempt in full
    expect(written("2")).toBeGreaterThan(0); // the first retry got only the remaining budget
    expect(written("3")).toBe(0); // the spent budget gave the second retry nothing
  });
});
