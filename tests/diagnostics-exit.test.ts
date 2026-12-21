import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { build } from "esbuild";
import { beforeAll, describe, expect, it } from "vitest";

// Real child processes over the src path: a principal (org-agent) process that dies through
// process.exit(1) must still surface a fatal fixture refusal and persist its last diverted line.
// Host detection is real: process.argv[1] points at a CLI beside an actual package manifest.
let root: string;
let driver: string;
let firstLoadDriver: string;
let deferredExitDriver: string;

const FIRST_LOAD_DRIVER = `
import register from ${JSON.stringify(path.resolve("src/extension-bootstrap.ts"))};
import { flushFabricDiagnostics, fabricDiagnosticsFile } from ${JSON.stringify(path.resolve("src/core/diagnostics.ts"))};
import fsSync from "node:fs";
const handlers = new Map();
const pi = new Proxy({}, { get(_target, name) {
  if (name === "events") return { on: () => () => {}, emit: () => {} };
  if (name === "on") return (event, handler) => { handlers.set(event, [...(handlers.get(event) ?? []), handler]); };
  if (name === "getActiveTools" || name === "getAllTools") return () => [];
  if (name === "registerTool" || name === "registerCommand" || name === "registerProvider" || name === "registerMessageRenderer" || name === "setActiveTools") return () => {};
  if (name === "getThinkingLevel") return () => "off";
  if (name === "hostCapabilities") return {};
  return () => {};
} });
await register(pi);
const context = { cwd: process.cwd(), hasUI: true, mode: "tui",
  sessionManager: { getSessionId: () => "tui-first-load", getSessionFile: () => undefined,
    getEntries: () => [], getBranch: () => [], getLeafId: () => null },
  ui: { notify: () => {}, setStatus: () => {} } };
// Extension setup, including tool capture, ran before session_start. Invoking the handlers now marks
// terminal ownership; their later bootstrap work is irrelevant to where the first-load warning went.
for (const start of handlers.get("session_start") ?? []) {
  void Promise.resolve(start({ reason: "startup" }, context)).catch(() => {});
}
await new Promise(resolve => setImmediate(resolve));
await flushFabricDiagnostics();
const file = fabricDiagnosticsFile("tui-first-load");
process.stdout.write(JSON.stringify({ file, records: fsSync.existsSync(file) ? fsSync.readFileSync(file, "utf8") : "" }) + "\\n");
process.exit(0);
`;

const DEFERRED_EXIT_DRIVER = `
import { deferDiagnosticsUntilTerminalOwned, diagnostics } from ${JSON.stringify(path.resolve("src/core/diagnostics.ts"))};
deferDiagnosticsUntilTerminalOwned();
// A terminal-bound warning (logDiagnostic is log-only and never reaches stderr).
diagnostics.warn("tests/deferred-exit", "HELD-EXIT-MARKER");
if (process.env.DEFERRED_EXIT_MODE === "throw") throw new Error("HELD-EXIT-THROW");
process.exit(1);
`;

const DRIVER = `
import { registerFabricFixture } from ${JSON.stringify(path.resolve("src/guards/fixture-mode.ts"))};
import { configureFabricDiagnostics, diagnostics, flushFabricDiagnostics, setDiagnosticsTerminalOwned } from ${JSON.stringify(path.resolve("src/core/diagnostics.ts"))};
import { MeshStore } from ${JSON.stringify(path.resolve("src/mesh/store.ts"))};
import { ParticipantDirectory } from ${JSON.stringify(path.resolve("src/topology/participant-directory.ts"))};
import { readHostLease } from ${JSON.stringify(path.resolve("src/topology/host-leases.ts"))};
import childProcess from "node:child_process";
import fsSync from "node:fs";
import { emitMeshJournalAlarm } from ${JSON.stringify(path.resolve("src/core/atomic-write.ts"))};
const [mode, fakeCli] = process.argv.slice(2);
if (fakeCli) process.argv[1] = fakeCli;
if (mode === "fixture") {
  const calls = [];
  const record = name => (...args) => { calls.push(name); };
  const pi = new Proxy({}, { get: (_target, name) => record(String(name)) });
  registerFabricFixture(pi);
  process.stdout.write("REGISTERED " + JSON.stringify(calls) + "\\n");
} else if (mode === "fatal") {
  configureFabricDiagnostics("principal-session");
  for (let i = 0; i < 20; i++) diagnostics.error("src/flood.ts", "x".repeat(64 * 1024));
  diagnostics.error("src/fatal.ts", "FATAL-MARKER diverted immediately before exit");
  process.exit(1);
} else if (mode === "warning") {
  configureFabricDiagnostics("principal-session");
  diagnostics.warn("src/nonfatal.ts", "NONFATAL-MARKER private warning");
} else if (mode === "tui-warning" || mode === "headless-warning") {
  // A non-principal Main: the session_start wiring marks the terminal as owned only in TUI mode.
  configureFabricDiagnostics("principal-session");
  setDiagnosticsTerminalOwned(mode === "tui-warning");
  diagnostics.warn("src/topology/bridge-alarms.ts", "TUI-MARKER fabric.alarm.mesh-outage");
} else if (mode === "tui-journal-alarm" || mode === "headless-journal-alarm") {
  // stderr IS the journal (JOURNAL_STREAM names fd 2). Record, never run, the independent journal writer.
  const stat = fsSync.fstatSync(2, { bigint: true });
  process.env.JOURNAL_STREAM = stat.dev + ":" + stat.ino;
  const mirrored = [];
  childProcess.execFile = (file, args) => { mirrored.push([file, ...args].join(" ")); return { unref() {}, stdin: { on() {}, end() {} } }; };
  configureFabricDiagnostics("principal-session");
  setDiagnosticsTerminalOwned(mode === "tui-journal-alarm");
  emitMeshJournalAlarm({ label: "mesh bridge test", state: "outage", sinceMs: 1, durationMs: 5, reason: "JOURNAL-MARKER" });
  await flushFabricDiagnostics();
  process.stdout.write("MIRRORED " + JSON.stringify(mirrored) + "\\n");
} else if (mode === "tui-lease-late" || mode === "resident-lease-late") {
  // A headless resident host never binds a diagnostics session and owns no terminal.
  if (mode === "tui-lease-late") { configureFabricDiagnostics("principal-session"); setDiagnosticsTerminalOwned(true); }
  const identity = { id: "session:late", name: "late", kind: "main" };
  const directory = new ParticipantDirectory(new MeshStore(process.cwd(), 65536, 1000), {
    enabled: true, identity, hostId: identity.id, rootId: identity.id,
    heartbeatMs: 100, leaseMs: 200, reapDeadHosts: false, random: () => 0.5,
  });
  directory.registerSource(() => [{ format: 1, id: identity.id, kind: "root", rootId: identity.id,
    ownerHostId: identity.id, ownerIdentityId: identity.id, name: "late", status: "running", runner: "pi",
    transport: "host", capabilities: ["followUp"], controlProtocol: "v1", startedAt: 1, updatedAt: 1 }]);
  await directory.start();
  // Block the event loop past the lease so the real heartbeat timer fires late.
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 450);
  // Close only after the late renewal is observable: its lease carries the lateness the warning reported.
  const deadline = Date.now() + 10000;
  while (!((readHostLease(process.cwd(), identity.id)?.renewalMaxLateMs ?? 0) > 200)) {
    if (Date.now() > deadline) { process.stdout.write("NO-LATE-RENEWAL\\n"); process.exit(2); }
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  await directory.close();
  await flushFabricDiagnostics();
}
`;

beforeAll(async () => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-diagnostics-exit-"));
  driver = path.join(root, "driver.mjs");
  await build({ stdin: { contents: DRIVER, resolveDir: process.cwd() }, outfile: driver,
    bundle: true, packages: "external", platform: "node", format: "esm", logLevel: "silent" });
  firstLoadDriver = path.join(root, "first-load-driver.mjs");
  await build({ stdin: { contents: FIRST_LOAD_DRIVER, resolveDir: process.cwd() }, outfile: firstLoadDriver,
    bundle: true, packages: "external", platform: "node", format: "esm", logLevel: "silent" });
  deferredExitDriver = path.join(root, "deferred-exit-driver.mjs");
  await build({ stdin: { contents: DEFERRED_EXIT_DRIVER, resolveDir: process.cwd() }, outfile: deferredExitDriver,
    bundle: true, packages: "external", platform: "node", format: "esm", logLevel: "silent" });
  // The driver lives in the temp root; resolve the extension's host-package imports from this checkout.
  fs.symlinkSync(path.resolve("node_modules"), path.join(root, "node_modules"), process.platform === "win32" ? "junction" : "dir");
}, 60000);

const fakeHost = (version: string): string => {
  const hostRoot = fs.mkdtempSync(path.join(root, "host-"));
  const cli = path.join(hostRoot, "cli.js");
  fs.writeFileSync(cli, "");
  fs.writeFileSync(path.join(hostRoot, "package.json"), JSON.stringify({ name: "@earendil-works/pi-coding-agent", version }));
  return cli;
};

const run = (mode: string, extraEnv: Record<string, string> = {}, cli?: string) => {
  const home = fs.mkdtempSync(path.join(root, "home-"));
  const agentDir = path.join(home, "agent");
  const child = spawnSync(process.execPath, [driver, mode, ...(cli ? [cli] : [])], {
    cwd: home, encoding: "utf8", timeout: 15000,
    env: { PATH: process.env.PATH, HOME: home, TMPDIR: home, PI_CODING_AGENT_DIR: agentDir,
      SMARTY_ROLE: "org-agent@test", ...extraEnv },
  });
  const file = path.join(agentDir, "fabric", "diagnostics", "principal-session.jsonl");
  return { ...child, agentDir, file };
};

// The lease-late children delete their lease on close: they keep the harness's deletion guard (NODE_OPTIONS
// --import), whose one install banner on stderr is not a diagnostic.
const guarded = { NODE_OPTIONS: process.env.NODE_OPTIONS ?? "" };
const withoutGuardBanner = (stderr: string) => stderr.replace(/^hosted-only \([^)\n]*\): push and let CI run it\n/m, "");

const records = (file: string) => fs.readFileSync(file, "utf8").trim().split("\n").map(line => JSON.parse(line));

describe("principal diagnostics across process.exit", () => {
  it.each(["0.80.6", "0.85.1"])("org-agent fixture on unsupported host %s refuses on stderr and exits 1", version => {
    const result = run("fixture", { PI_FABRIC_FIXTURE: "1" }, fakeHost(version));
    expect(result.error).toBeUndefined();
    expect(result.signal).toBeNull();
    expect(result.status).toBe(1);
    expect(result.stdout).not.toContain("REGISTERED");
    expect(result.stderr).toContain("Refusing read-only fixture: requires Pi >= 0.86.0");
    expect(result.stderr).toContain(`detected ${version}`);
    expect(result.stderr).toContain("Upgrade Pi");
  });

  it("org-agent fixture on an unknown host (no manifest) also refuses visibly", () => {
    const hostRoot = fs.mkdtempSync(path.join(root, "bare-"));
    const cli = path.join(hostRoot, "cli.js");
    fs.writeFileSync(cli, "");
    const result = run("fixture", { PI_FABRIC_FIXTURE: "1" }, cli);
    expect(result.status).toBe(1);
    expect(result.stdout).not.toContain("REGISTERED");
    expect(result.stderr).toContain("Refusing read-only fixture");
  });

  it("persists the diverted diagnostic emitted immediately before process.exit(1) privately and bounded", () => {
    const result = run("fatal");
    expect(result.signal).toBeNull();
    expect(result.status).toBe(1);
    expect(result.stderr).not.toContain("FATAL-MARKER");
    expect(result.stderr).not.toContain("xxxxxxxx");
    expect(fs.existsSync(result.file)).toBe(true);
    const stat = fs.statSync(result.file);
    expect(stat.size).toBeLessThanOrEqual(1024 * 1024);
    if (process.platform !== "win32") {
      expect(stat.mode & 0o777).toBe(0o600);
      expect(fs.statSync(path.dirname(result.file)).mode & 0o077).toBe(0);
    }
    const last = records(result.file).at(-1);
    expect(last).toEqual({ at: expect.any(String), level: "error", source: "src/fatal.ts",
      message: "FATAL-MARKER diverted immediately before exit" });
  });

  it("a runner import failure during first load stays off a TUI pane's stderr", () => {
    const hostRoot = fs.mkdtempSync(path.join(root, "first-load-host-"));
    fs.mkdirSync(path.join(hostRoot, "dist"));
    fs.writeFileSync(path.join(hostRoot, "package.json"),
      JSON.stringify({ name: "@earendil-works/pi-coding-agent", version: "1.0.0", type: "module" }));
    fs.writeFileSync(path.join(hostRoot, "dist", "index.js"),
      'throw new Error("FIRST-LOAD-RUNNER-IMPORT-MARKER");\n');
    const home = fs.mkdtempSync(path.join(root, "first-load-home-"));
    const agentDir = path.join(home, "agent");
    const result = spawnSync(process.execPath, [firstLoadDriver], {
      cwd: home, encoding: "utf8", timeout: 30000,
      env: { PATH: process.env.PATH, HOME: home, TMPDIR: home, PI_CODING_AGENT_DIR: agentDir,
        PI_PACKAGE_DIR: hostRoot, PI_FABRIC_MESH_ROOT: path.join(home, "mesh"),
        SMARTY_ROLE: "project-agent" },
    });
    expect(result.error).toBeUndefined();
    expect(result.signal).toBeNull();
    expect(result.status, result.stderr || result.stdout).toBe(0);
    expect(result.stderr).not.toContain("skipped runner import");
    expect(result.stderr).not.toContain("FIRST-LOAD-RUNNER-IMPORT-MARKER");
    const file = path.join(agentDir, "fabric", "diagnostics", "tui-first-load.jsonl");
    expect(fs.existsSync(file)).toBe(true);
    expect(records(file)).toContainEqual({ at: expect.any(String), level: "warning",
      source: "src/capture/interceptor.ts",
      message: expect.stringContaining("FIRST-LOAD-RUNNER-IMPORT-MARKER") });
  }, 60000);

  it("held diagnostics are written to stderr when the process exits before session_start", () => {
    const home = fs.mkdtempSync(path.join(root, "deferred-exit-home-"));
    const result = spawnSync(process.execPath, [deferredExitDriver], {
      cwd: home, encoding: "utf8", timeout: 30000,
      env: { PATH: process.env.PATH, HOME: home, TMPDIR: home,
        PI_CODING_AGENT_DIR: path.join(home, "agent"),
        PI_FABRIC_MESH_ROOT: path.join(home, "mesh"),
        SMARTY_ROLE: "project-agent", DEFERRED_EXIT_MODE: "exit" },
    });
    expect(result.error).toBeUndefined();
    expect(result.signal).toBeNull();
    expect(result.status, result.stderr || result.stdout).toBe(1);
    expect(result.stderr).toContain("HELD-EXIT-MARKER");
  }, 60000);

  it("held diagnostics are written to stderr when a fatal error ends the process before session_start", () => {
    const home = fs.mkdtempSync(path.join(root, "deferred-throw-home-"));
    const result = spawnSync(process.execPath, [deferredExitDriver], {
      cwd: home, encoding: "utf8", timeout: 30000,
      env: { PATH: process.env.PATH, HOME: home, TMPDIR: home,
        PI_CODING_AGENT_DIR: path.join(home, "agent"),
        PI_FABRIC_MESH_ROOT: path.join(home, "mesh"),
        SMARTY_ROLE: "project-agent", DEFERRED_EXIT_MODE: "throw" },
    });
    expect(result.error).toBeUndefined();
    expect(result.signal).toBeNull();
    expect(result.status, result.stderr || result.stdout).toBe(1);
    expect(result.stderr).toContain("HELD-EXIT-MARKER");
  }, 60000);

  it.each(["exit", "throw"] as const)("a principal's held diagnostics reach its private log exactly once when it ends (%s) before session_start", mode => {
    const home = fs.mkdtempSync(path.join(root, `deferred-principal-${mode}-`));
    const agentDir = path.join(home, "agent");
    const result = spawnSync(process.execPath, [deferredExitDriver], {
      cwd: home, encoding: "utf8", timeout: 30000,
      env: { PATH: process.env.PATH, HOME: home, TMPDIR: home, PI_CODING_AGENT_DIR: agentDir,
        PI_FABRIC_MESH_ROOT: path.join(home, "mesh"), SMARTY_ROLE: "org-agent", DEFERRED_EXIT_MODE: mode },
    });
    expect(result.error).toBeUndefined();
    expect(result.status, result.stderr || result.stdout).toBe(1);
    expect(result.stderr).not.toContain("HELD-EXIT-MARKER");
    const file = path.join(agentDir, "fabric", "diagnostics", `process-${result.pid}.jsonl`);
    expect(fs.existsSync(file), `missing ${file}`).toBe(true);
    expect(fs.readFileSync(file, "utf8").split("HELD-EXIT-MARKER").length - 1).toBe(1);
  }, 60000);

  it("a TUI Main's warning goes to the private log, never onto the terminal it does not repaint", () => {
    const result = run("tui-warning", { SMARTY_ROLE: "project-agent" });
    expect(result.status).toBe(0);
    expect(result.stderr).not.toContain("TUI-MARKER");
    expect(records(result.file)).toEqual([{ at: expect.any(String), level: "warning",
      source: "src/topology/bridge-alarms.ts", message: "TUI-MARKER fabric.alarm.mesh-outage" }]);
  });

  it("a TUI Main's host lease late warning goes to the private log, never onto the terminal", () => {
    const result = run("tui-lease-late", { SMARTY_ROLE: "project-agent", ...guarded });
    expect(result.status).toBe(0);
    expect(result.stderr).not.toContain("host lease renewal");
    expect(withoutGuardBanner(result.stderr)).toBe("");
    expect(records(result.file)).toContainEqual({ at: expect.any(String), level: "warning",
      source: "src/topology/participant-directory.ts",
      message: expect.stringMatching(/^\[fabric\] host lease renewal session:late ran \d+ ms late \(TTL 200 ms\)$/) });
  });

  it("a principal's headless resident keeps the host lease late warning on its captured stderr", () => {
    const result = run("resident-lease-late", guarded);
    expect(result.status).toBe(0);
    expect(result.stderr).toMatch(/\[fabric\] host lease renewal session:late ran \d+ ms late \(TTL 200 ms\)/);
    expect(fs.existsSync(result.file)).toBe(false);
  });

  it("a TUI Main with journal-backed stderr still sends the mesh alarm to the journal, off the pane", () => {
    const result = run("tui-journal-alarm", { SMARTY_ROLE: "project-agent" });
    expect(result.status).toBe(0);
    expect(result.stderr).not.toContain("JOURNAL-MARKER");
    // The independent journal writer exists only on Linux; elsewhere nothing is invoked.
    if (process.platform === "linux") expect(result.stdout).toContain("/usr/bin/systemd-cat --identifier");
    else expect(result.stdout).toContain("MIRRORED []");
    expect(records(result.file)).toContainEqual(expect.objectContaining({ level: "warning",
      message: expect.stringContaining("JOURNAL-MARKER") }));
  });

  it("counterexample: a headless Main's journal-backed stderr carries the alarm once, with no second copy", () => {
    const result = run("headless-journal-alarm", { SMARTY_ROLE: "project-agent" });
    expect(result.status).toBe(0);
    expect(result.stderr).toContain("JOURNAL-MARKER");
    expect(result.stdout).toContain("MIRRORED []");
  });

  it("counterexample: a headless non-principal Main keeps its warning on stderr for its journal", () => {
    const result = run("headless-warning", { SMARTY_ROLE: "project-agent" });
    expect(result.status).toBe(0);
    expect(result.stderr).toContain("TUI-MARKER");
    expect(fs.existsSync(result.file)).toBe(false);
  });

  it("counterexample: a nonfatal principal Main warning diverts to the log, not stderr", () => {
    const result = run("warning");
    expect(result.status).toBe(0);
    expect(result.stderr).toBe("");
    expect(records(result.file)).toEqual([{ at: expect.any(String), level: "warning",
      source: "src/nonfatal.ts", message: "NONFATAL-MARKER private warning" }]);
    if (process.platform !== "win32") expect(fs.statSync(result.file).mode & 0o777).toBe(0o600);
  });
});
