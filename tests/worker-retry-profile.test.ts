import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AgentManager } from "../src/agents/manager.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { pathToFileURL } from "node:url";
import { applyTaskRetryDefaults, prepareRetryProfile, PI_TASK_RETRY_SETTINGS, taskRetrySettings, resolveRetrySdk } from "../src/worker/retry-profile.js";
import { retryableProviderError } from "../src/worker/provider-error.js";
import { isRetryableAssistantError } from "@earendil-works/pi-ai/compat";
import type { AssistantMessage } from "@earendil-works/pi-ai";
const roots: string[] = [];
const setup = () => {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-retry-profile-")); roots.push(cwd);
  const original = path.join(cwd, "original"); fs.mkdirSync(original);
  const settings = path.join(original, "settings.json");
  fs.writeFileSync(settings, JSON.stringify({ extensions: ["../hooks/one.ts", "!hooks/two.ts"], packages: ["../package"], sessionDir: "sessions" }));
  fs.writeFileSync(path.join(original, "models.json"), "{}");
  return { cwd, original, settings, target: path.join(cwd, "child"), env: { PI_CODING_AGENT_DIR: original } };
};
afterEach(() => { for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true }); });
describe("native task retry profile", () => {
  it("changes only the child's in-memory retry settings and keeps the canonical profile", async () => {
    const s = setup(); const before = fs.readFileSync(s.settings, "utf8");
    expect(prepareRetryProfile(s.cwd, s.target, s.env)).toBe(s.original);
    const binary = path.resolve(process.env.FABRIC_OVERLOAD_TEST_PI_BINARY ?? "node_modules/@earendil-works/pi-coding-agent/dist/cli.js");
    const sdkDirectory = resolveRetrySdk(binary)!;
    expect(sdkDirectory).toBe(path.dirname(fs.realpathSync(binary)));
    const { SettingsManager } = await import(pathToFileURL(path.join(sdkDirectory, "index.js")).href);
    const main = SettingsManager.create(s.cwd, s.original);
    const child = SettingsManager.create(s.cwd, s.original);
    const mainRetry = main.getRetrySettings();
    applyTaskRetryDefaults(child);
    expect(child.getRetrySettings()).toEqual({ enabled: true, ...PI_TASK_RETRY_SETTINGS });
    expect(main.getRetrySettings()).toEqual(mainRetry);
    expect(taskRetrySettings(0.05)).toEqual({ maxRetries: 6, baseDelayMs: 250, maxAgentDelayMs: 8000 });
    expect(child.getGlobalSettings().extensions).toEqual(["../hooks/one.ts", "!hooks/two.ts"]);
    expect(child.getGlobalSettings().packages).toEqual(["../package"]);
    expect(fs.existsSync(s.target)).toBe(false);
    expect(fs.readFileSync(s.settings, "utf8")).toBe(before);
    expect(s.env.PI_CODING_AGENT_DIR).toBe(s.original);
  });
  it.each(["global", "project"])("preserves any explicit %s retry settings, including disabled retry", scope => {
    const s = setup(); const file = scope === "global" ? s.settings : path.join(s.cwd, ".pi", "settings.json");
    fs.mkdirSync(path.dirname(file), { recursive: true });
    const before = JSON.stringify({ retry: { enabled: false, maxRetries: 1, baseDelayMs: 77 } });
    fs.writeFileSync(file, before);
    expect(prepareRetryProfile(s.cwd, s.target, s.env)).toBeUndefined();
    expect(fs.readFileSync(file, "utf8")).toBe(before);
    expect(fs.existsSync(s.target)).toBe(false);
  });
  it("keeps task defaults across native setters and reload without changing Main or persisting retry", async () => {
    const s = setup();
    const binary = path.resolve(process.env.FABRIC_OVERLOAD_TEST_PI_BINARY ?? "node_modules/@earendil-works/pi-coding-agent/dist/cli.js");
    const { SettingsManager } = await import(pathToFileURL(path.join(path.dirname(binary), "index.js")).href);
    const main = SettingsManager.create(s.cwd, s.original);
    const child = SettingsManager.create(s.cwd, s.original);
    const mainRetry = main.getRetrySettings();
    applyTaskRetryDefaults(child);
    for (const mutate of [() => child.setSteeringMode("all"), () => child.setFollowUpMode("all"), () => child.reload()]) {
      await mutate();
      await child.flush();
      expect(child.getRetrySettings()).toEqual({ enabled: true, ...PI_TASK_RETRY_SETTINGS });
      expect(main.getRetrySettings()).toEqual(mainRetry);
      expect(child.getGlobalSettings()).not.toHaveProperty("retry");
      expect(JSON.parse(fs.readFileSync(s.settings, "utf8"))).not.toHaveProperty("retry");
    }
    // A native explicit retry control must also supersede the fallback immediately.
    child.setRetryEnabled(false);
    expect(child.getRetrySettings()).toEqual({ ...mainRetry, enabled: false });
    await child.flush();
  });
  it.each(["global", "project"])("honors explicit %s retry settings introduced after task admission and reloaded", async scope => {
    const s = setup();
    const binary = path.resolve(process.env.FABRIC_OVERLOAD_TEST_PI_BINARY ?? "node_modules/@earendil-works/pi-coding-agent/dist/cli.js");
    const { SettingsManager } = await import(pathToFileURL(path.join(path.dirname(binary), "index.js")).href);
    const child = SettingsManager.create(s.cwd, s.original, { projectTrusted: true });
    applyTaskRetryDefaults(child);
    expect(child.getRetrySettings()).toEqual({ enabled: true, ...PI_TASK_RETRY_SETTINGS });
    const file = scope === "global" ? s.settings : path.join(s.cwd, ".pi", "settings.json");
    fs.mkdirSync(path.dirname(file), { recursive: true });
    const retry = { enabled: false, maxRetries: 1, baseDelayMs: 77, maxAgentDelayMs: 99 };
    fs.writeFileSync(file, JSON.stringify({ retry }));
    await child.reload();
    child.setSteeringMode("all"); child.setFollowUpMode("all");
    await child.flush();
    expect(child.getRetrySettings()).toEqual(retry);
    expect(JSON.parse(fs.readFileSync(file, "utf8")).retry).toEqual(retry);
  });
  it("serializes Main and task refresh updates through the installed FileAuthStorageBackend", async () => {
    const s = setup();
    const mainPath = path.join(s.original, "auth.json");
    fs.writeFileSync(mainPath, "{}"); // Synthetic stores only; never use the launching profile.
    const profile = prepareRetryProfile(s.cwd, s.target, s.env) ?? s.original;
    const binary = path.resolve(process.env.FABRIC_OVERLOAD_TEST_PI_BINARY ?? "node_modules/@earendil-works/pi-coding-agent/dist/cli.js");
    const { FileAuthStorageBackend } = await import(pathToFileURL(path.join(path.dirname(binary), "core/auth-storage.js")).href);
    const main = new FileAuthStorageBackend(mainPath);
    const task = new FileAuthStorageBackend(path.join(profile, "auth.json"));
    let release!: () => void;
    let acquired!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    const entered = new Promise<void>(resolve => { acquired = resolve; });
    let mainHeld = false;
    let overlappingLocks = false;
    const mainUpdate = main.withLockAsync(async (current: string) => {
      mainHeld = true; acquired();
      await held;
      mainHeld = false;
      return { result: undefined, next: JSON.stringify({ ...JSON.parse(current), main: true }) };
    }, { signal: AbortSignal.timeout(5000) });
    await entered;
    const taskUpdate = task.withLockAsync(async (current: string) => {
      overlappingLocks ||= mainHeld;
      return { result: undefined, next: JSON.stringify({ ...JSON.parse(current), task: true }) };
    }, { signal: AbortSignal.timeout(5000) });
    // Hold a real asynchronous refresh long enough for an alias lock to enter.
    await new Promise(resolve => setTimeout(resolve, 200));
    release();
    await Promise.all([mainUpdate, taskUpdate]);
    const contents = JSON.parse(fs.readFileSync(mainPath, "utf8"));
    if (process.env.FABRIC_OVERLOAD_TEST_EVIDENCE_DIR) {
      fs.mkdirSync(process.env.FABRIC_OVERLOAD_TEST_EVIDENCE_DIR, { recursive: true });
      fs.writeFileSync(path.join(process.env.FABRIC_OVERLOAD_TEST_EVIDENCE_DIR, "auth-lock.json"), JSON.stringify({ binary, overlappingLocks, contents }, null, 2));
    }
    expect({ overlappingLocks, contents }).toEqual({ overlappingLocks: false, contents: { main: true, task: true } });
  });
  it("records opaque launcher fallback without adding a run warning", async () => {
    const s = setup(); const before = fs.readFileSync(s.settings, "utf8");
    vi.stubEnv("PI_CODING_AGENT_DIR", s.original);
    const manager = new AgentManager(s.cwd, DEFAULT_FABRIC_CONFIG.agents, {
      workerPath: path.resolve(process.env.FABRIC_OVERLOAD_TEST_WORKER ?? "src/worker.ts"),
      piBinary: path.resolve("tests/fixtures/fake-pi-rpc.mjs"), runRoot: path.join(s.cwd, "runs"),
    });
    try {
      const result = await manager.run({ task: "Use the selected custom launcher", cwd: s.cwd, transport: "process", extensions: false });
      expect(result.status).toBe("completed");
      expect(result.warnings ?? []).toEqual([]);
      const events = fs.readFileSync(result.logFile!, "utf8").trim().split("\n").map(line => JSON.parse(line));
      expect(events.filter(event => event.type === "fabric_retry_profile")).toEqual([{
        type: "fabric_retry_profile", mode: "launcher", reason: "sdk_unavailable",
        message: "Selected Pi launcher has no discoverable native SDK; preserving its retry settings and canonical auth path (Fabric same-session recovery remains enabled)",
      }]);
      expect(events.filter(event => event.type === "worker_warning")).toEqual([]);
      expect(fs.readFileSync(s.settings, "utf8")).toBe(before);
      expect(fs.existsSync(s.target)).toBe(false);
    } finally {
      await manager.close();
      vi.unstubAllEnvs();
    }
  });
  it("never substitutes Fabric's peer SDK for an opaque or missing launcher", () => {
    const s = setup();
    const launcher = path.join(s.original, "custom-launcher.js");
    fs.writeFileSync(launcher, "// custom Pi launcher");
    expect(resolveRetrySdk(launcher)).toBeUndefined();
    expect(resolveRetrySdk(path.join(s.cwd, "missing-pi"))).toBeUndefined();
  });
  it("does not mask malformed settings", () => {
    const s = setup(); fs.writeFileSync(s.settings, "{");
    expect(() => prepareRetryProfile(s.cwd, s.target, s.env)).toThrow();
    expect(fs.existsSync(s.target)).toBe(false);
  });
});
describe("Pi-equivalent transient provider classification", () => {
  it.each(["503 server_is_overloaded", "502 Bad Gateway", "429 Too Many Requests", "500 internal error", "fetch failed", "other side closed", "terminated", "stream ended before a terminal response event", "socket hang up", "400 invalid_request_error", "401 unauthorized", "insufficient_quota", "Monthly usage limit reached", "billing exhausted"])("classifies %s like Pi", errorMessage => {
    expect(retryableProviderError(errorMessage)).toBe(isRetryableAssistantError({ stopReason: "error", errorMessage } as AssistantMessage));
  });
  // Four recorded resume errors had the same line shapes. Keep only those
  // shapes, the typed diagnostic, and each 5xx-like substring in its position.
  it.each(["aaaaaaa507aaaaaa", "a553aaaaaaaaaaaa", "aaaaaaaaaaaa582a", "aaaaaa556aaa573a"])(
    "does not treat launcher scope suffix %s as provider overload", suffix => {
      const error = [
        `test-launcher: private task cgroup found; no changes made; keeping limits (test cgroup /example.slice/task.slice/fabric-task-42-${suffix}.scope)`,
        "[test-fabric] test.phase did finish: using /placeholder/root/.test/runs/test-task-example; key=value; key=value",
        '{"event":"test.extension-example-action-failed","detail":"placeholder"}',
        "test-launcher-cleanup: skipped: test-local task result retained",
        "",
        "INPUT_ADMISSION_SHUTDOWN: session_shutdown cleanup incomplete: deadline exceeded 1000 ms",
      ].join("\n");
      expect(retryableProviderError(error.replace(suffix, "a".repeat(suffix.length)))).toBe(false);
      expect(retryableProviderError(error)).toBe(false);
    });
  it.each(["fabric-task-42-aabefaa.scope", "/tmp/jobs/503/report", "build status 503.log", "HTTP 502-upstream", "path/status-503.txt", "status 5030", "version 503"])(
    "does not use a non-status number in %s", error => expect(retryableProviderError(error)).toBe(false));
  it.each([
    "HTTP 502", "HTTP/1.1 502 Bad Gateway", "status 503", "status: 504", '{"status":503}',
    "503 Service Unavailable", "offline API error (502): bad gateway", "Provider request failed (503)", "Provider request failed (429)",
  ])("recognizes a delimited provider status in %s", error => expect(retryableProviderError(error)).toBe(true));
  it("does not retry context overflow or deterministic 400 errors with retry-like text", () => {
    expect(retryableProviderError("400 invalid request: 503 tokens")).toBe(false);
    expect(retryableProviderError("maximum context length exceeded, service unavailable")).toBe(false);
  });
});
