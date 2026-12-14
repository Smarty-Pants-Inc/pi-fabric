import { execFile, spawnSync } from "node:child_process";
import { promisify } from "node:util";
import type { AgentRunRecord } from "../src/agents/types.js";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createRequire } from "node:module";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AgentManager } from "../src/agents/manager.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";

const roots: string[] = [];
const managers: AgentManager[] = [];
afterEach(async () => {
  await Promise.all(managers.splice(0).map(manager => manager.close()));
  vi.unstubAllEnvs();
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});

// A Pi-managed installation has production dependencies, but no physical host
// peers. Do not symlink the checkout's node_modules or leave fixtures inside it.
const runtimeCli = path.resolve("node_modules/@earendil-works/pi-coding-agent/dist/cli.js");
const hostPeers = ["@earendil-works/pi-coding-agent", "@earendil-works/pi-ai", "@earendil-works/pi-agent-core", "@earendil-works/pi-tui",
  "@earendil-works/pi-durable", "@earendil-works/chord", "typebox"];
function installation(piBinary = runtimeCli) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-durable-install-"));
  roots.push(root);
  fs.cpSync(path.resolve("dist"), path.join(root, "dist"), { recursive: true });
  fs.writeFileSync(path.join(root, "package.json"), '{"type":"module"}');
  const manifest = JSON.parse(fs.readFileSync("package.json", "utf8"));
  for (const name of Object.keys(manifest.dependencies)) {
    const target = path.join(root, "node_modules", name);
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.symlinkSync(fs.realpathSync(path.join("node_modules", name)), target, process.platform === "win32" ? "junction" : "dir");
  }
  const require = createRequire(path.join(root, "package.json"));
  for (const name of hostPeers) {
    expect(fs.existsSync(path.join(root, "node_modules", name))).toBe(false);
    expect(() => require.resolve(name)).toThrow();
  }
  const agentDir = path.join(root, "agent");
  fs.mkdirSync(agentDir);
  fs.copyFileSync("tests/fixtures/durable-pi-extension.ts", path.join(root, "offline-extension.ts"));
  fs.writeFileSync(path.join(agentDir, "settings.json"), JSON.stringify({
    extensions: [path.join(root, "offline-extension.ts")],
    defaultProvider: "durable-offline", defaultModel: "test",
    compaction: { enabled: false }, retry: { enabled: false },
  }));
  for (const key of ["PI_FABRIC_DEPTH", "PI_FABRIC_BUDGET", "PI_FABRIC_BUDGET_FILE", "PI_FABRIC_BUDGET_ID",
    "PI_FABRIC_WRITE_POLICY", "PI_FABRIC_TOOL_ALLOWLIST", "PI_FABRIC_SCOPE", "PI_FABRIC_LINEAGE"]) vi.stubEnv(key, undefined);
  vi.stubEnv("PI_CODING_AGENT_DIR", agentDir);
  vi.stubEnv("DURABLE_TEST_FAUX_MODULE", import.meta.resolve("@earendil-works/pi-ai/providers/faux"));
  vi.stubEnv("DURABLE_TEST_FILE", path.join(root, "fixture.txt"));
  fs.writeFileSync(path.join(root, "fixture.txt"), "installed durable worker works");
  const manager = new AgentManager(root, {
    ...DEFAULT_FABRIC_CONFIG.agents, runner: "pi-durable", transport: "process", extensions: true,
    timeoutMs: 20000, maxConcurrent: 1, sessionExport: false,
  }, { workerPath: path.join(root, "dist/worker.js"), runRoot: path.join(root, "runs"), fullCodeMode: false,
    piBinary,
  });
  managers.push(manager);
  return { root, manager };
}

const bunAvailable = spawnSync("bun", ["--version"], { timeout: 5000 }).status === 0;

describe("installed durable worker without host peers", () => {
  it.skipIf(!bunAvailable)("runs the parent and durable SDK worker under Bun without host peers", async () => {
    const { root } = installation();
    const taskFile = path.join(root, "task.txt");
    const statusFile = path.join(root, "bun-status.json");
    fs.writeFileSync(taskFile, "read fixture");
    const flags = {
      id: "bun-probe", name: "bun-probe", runner: "pi-durable", cwd: root,
      "task-file": taskFile, "status-file": statusFile,
      "lifecycle-file": path.join(root, "bun-lifecycle.jsonl"), "log-file": path.join(root, "bun-events.jsonl"),
      "pi-binary": runtimeCli, "claude-binary": "unused", "veda-binary": "unused",
      "veda-backend": "agy", "veda-persona": "unused", "timeout-ms": "20000", depth: "1",
      "full-code-mode": "false", extensions: "true", tools: '["read"]', "granted-risks": "[]", transport: "process",
    };
    const child = await promisify(execFile)("bun", [path.join(root, "dist/worker.js"),
      ...Object.entries(flags).flatMap(([key, value]) => [`--${key}`, value])],
    { cwd: root, timeout: 25000, maxBuffer: 100000 }).then(
      output => ({ ...output, exitCode: 0 }), error => ({ stderr: String(error.stderr), exitCode: error.code }),
    );
    expect(child, child.stderr).toMatchObject({ exitCode: 0 });
    const record = JSON.parse(fs.readFileSync(statusFile, "utf8")) as AgentRunRecord;
    expect(record.status, record.error).toBe("completed");
    expect(record.text).toContain("installed durable worker works");
    expect(record.toolCalls).toBe(1);
  }, 30000);

  it("runs SDK RPC, a discovered extension, and a real tool outside the checkout", async () => {
    const { manager } = installation();
    const result = await manager.run({ task: "read fixture", tools: ["read"] });
    expect(result.status, result.error).toBe("completed");
    expect(result.text).toContain("installed durable worker works");
    expect(result.toolCalls).toBe(1);
  }, 30000);

  it("ignores conflicting ambient Pi peers instead of mixing SDK instances", async () => {
    const { root, manager } = installation();
    for (const name of hostPeers) {
      const directory = path.join(root, "node_modules", name);
      fs.mkdirSync(directory, { recursive: true });
      fs.writeFileSync(path.join(directory, "package.json"), JSON.stringify({
        name, type: "module", exports: { ".": "./index.js", "./*": "./index.js" },
      }));
      fs.writeFileSync(path.join(directory, "index.js"), 'throw new Error("ambient Pi peer must not load");');
    }
    const result = await manager.run({ task: "read fixture", tools: ["read"] });
    expect(result.status, result.error).toBe("completed");
    expect(result.text).toContain("installed durable worker works");
  }, 30000);

  it("reports a missing runtime SDK without falling back to ambient Pi or the CLI", async () => {
    const { root, manager } = installation("forbidden-legacy-fallback");
    const target = path.join(root, "node_modules/@earendil-works/pi-coding-agent");
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.symlinkSync(fs.realpathSync("node_modules/@earendil-works/pi-coding-agent"), target, process.platform === "win32" ? "junction" : "dir");
    const result = await manager.run({ task: "read fixture", tools: ["read"] });
    expect(result.status).toBe("failed");
    expect(result.error).toContain("Durable Pi worker failed");
    expect(result.error).toContain("PI_FABRIC_PI_BINARY");
    expect(result.error).not.toContain("transport exited without a result");
  }, 30000);

  it.each(["missing", "mismatched"])("rejects a %s engine in the selected runtime", async mode => {
    const sdk = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-runtime-sdk-"));
    roots.push(sdk);
    const source = path.dirname(path.dirname(runtimeCli));
    fs.copyFileSync(path.join(source, "package.json"), path.join(sdk, "package.json"));
    fs.cpSync(path.join(source, "dist"), path.join(sdk, "dist"), { recursive: true });
    if (mode === "mismatched") {
      const engine = path.join(sdk, "node_modules/@earendil-works/pi-durable");
      fs.mkdirSync(engine, { recursive: true });
      fs.writeFileSync(path.join(engine, "package.json"), JSON.stringify({ name: "@earendil-works/pi-durable", version: "0.0.1" }));
    }
    const { manager } = installation(path.join(sdk, "dist/cli.js"));
    const result = await manager.run({ task: "read fixture", tools: ["read"] });
    expect(result.status).toBe("failed");
    const { version } = JSON.parse(fs.readFileSync(path.join(sdk, "package.json"), "utf8"));
    expect(result.error).toContain(mode === "missing"
      ? `Cannot resolve @earendil-works/pi-durable/package.json from the selected Pi runtime. Install @earendil-works/pi-durable@${version} alongside its SDK.`
      : `Durable workers require @earendil-works/pi-durable@${version} from the selected Pi runtime`);
  }, 30000);
});
