import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { DEFAULT_FABRIC_CONFIG, loadFabricConfig, normalizeFabricConfig } from "../src/config.js";
import { AgentManager } from "../src/agents/manager.js";
import { normalizeAgentRunRequest } from "../src/agents/request.js";
import { AgentInputError, RequiredInputMissingError } from "../src/agents/input-validation.js";
import { ProcessTransport } from "../src/agents/transports/process-transport.js";
import { TmuxTransport } from "../src/agents/transports/tmux-transport.js";
import { ScreenTransport } from "../src/agents/transports/screen-transport.js";
import { LocaltermTransport } from "../src/agents/transports/localterm-transport.js";
import { HerdrTransport } from "../src/agents/transports/herdr-transport.js";
import * as processUtils from "../src/agents/transports/process-utils.js";
import { AGENTS_ACTION_DESCRIPTORS } from "../src/providers/agents-actions.js";
import type { AgentTransportLaunch } from "../src/agents/types.js";
import { liveAgentPlacement, probeAgentPlacement } from "../src/agents/placement-config.js";
import type { InheritedSessionPin } from "../src/agents/session-pins.js";

const roots: string[] = [], managers: AgentManager[] = [];
beforeEach(() => {
  // Existing placement failures remain strict, independent of the invoking shell or user marker.
  const home = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-placement-home-")); roots.push(home);
  vi.stubEnv("HOME", home); vi.stubEnv("USERPROFILE", home);
  vi.spyOn(os, "homedir").mockReturnValue(home);
  vi.stubEnv("SMARTY_ALPHA", "0");
});
afterEach(async () => {
  await Promise.all(managers.splice(0).map(manager => manager.close()));
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
});
const fake = `import fs from 'node:fs'; import path from 'node:path';
const [mode, root, id, ...argv] = process.argv.slice(2);
const dir = path.join(root, id); fs.mkdirSync(dir, {recursive:true});
if (mode === 'launch') {
 fs.writeFileSync(path.join(dir,'argv.json'), JSON.stringify(argv));
 const task = argv.at(-1);
 if (task === 'require-refused') {
  const required = argv[argv.indexOf('--require') + 1];
  console.log('PREFLIGHT_REFUSED: ' + required + ': does not exist on target'); process.exit(3);
 }
 if (task === 'reject') { console.error('launcher rejected'); process.exit(3); }
 if (task === 'malformed') { console.log('no accepted receipt'); process.exit(0); }
 fs.writeFileSync(path.join(dir,'result.md'), task === 'pending' ? 'partial' : 'REMOTE: '+task);
 if (task !== 'pending' && task !== 'forge-pending') fs.writeFileSync(path.join(dir,'rc'), task === 'fail' ? '7' : '0');
 console.log('RYZEN2_TASK_ACCEPTED '+id+' on '+(task === 'forge' || task === 'forge-pending' ? 'ryzen3' : 'ryzen2')+' (unit smarty-task-'+id+').');
} else if (mode === 'cancel') {
 fs.writeFileSync(path.join(dir,'cancel-argv.json'), JSON.stringify(argv));
 fs.writeFileSync(path.join(dir,'cancelled'), 'yes');
 fs.writeFileSync(path.join(dir,'rc'),'124');
} else if (mode === 'unconfirmed') { console.log('cancel acknowledged without exit');
} else if (mode === 'poll') {
 fs.writeFileSync(path.join(dir,'poll-argv.json'), JSON.stringify(argv));
 const rc = path.join(dir,'rc');
 console.log(JSON.stringify(fs.existsSync(rc) ? {rc:fs.readFileSync(rc,'utf8').trim(),text:fs.readFileSync(path.join(dir,'result.md'),'utf8')} : {rc:null}));
} else if (mode === 'bad-poll') { console.log('not JSON'); }
`;
const fixture = (pollCommand = false, timeoutMs = 1_000, resolveInheritedSessionPins?: () => InheritedSessionPin[] | undefined, live = false) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-placement-")); roots.push(root);
  // Remote cwd fixtures are siblings of the caller's private TMPDIR, not its descendants.
  const callerTmp = path.join(root, "caller-tmp"); fs.mkdirSync(callerTmp); vi.stubEnv("TMPDIR", callerTmp);
  const profile = path.join(root, "profile"); fs.mkdirSync(profile); vi.stubEnv("PI_CODING_AGENT_DIR", profile);
  const launcher = path.join(root, "launcher.mjs"); fs.writeFileSync(launcher, fake);
  const results = path.join(root, "results");
  const raw = {
    default: "remote", sharedMounts: [root], command: [process.execPath, launcher, "launch", results, "{id}", "--host", "auto", "--minutes", "{minutes}", "--cwd", "{cwd}", "--model", "{model}", "--thinking", "{thinking}", "--", "{task}"],
    ...(pollCommand ? { resultCommand: [process.execPath, launcher, "poll", results, "{id}"] } : { resultDirectory: path.join(results, "{id}") }),
    // Cancellation and its receipt each launch Node; 300ms is not a portable startup budget.
    cancelCommand: [process.execPath, launcher, "cancel", results, "{id}"], pollIntervalMs: 10, commandTimeoutMs: 5_000,
  };
  const config = { ...DEFAULT_FABRIC_CONFIG.agents, timeoutMs, placement: normalizeFabricConfig({agents:{placement:raw}}).agents.placement! };
  const worker = path.join(root, "local.mjs");
  fs.writeFileSync(worker, `import fs from 'node:fs'; const args = new Map(); for(let i=2;i<process.argv.length;i+=2)args.set(process.argv[i],process.argv[i+1]); const now=Date.now(); fs.writeFileSync(args.get('--status-file'),JSON.stringify({id:args.get('--id'),name:args.get('--name'),task:'local',status:'completed',runner:'pi',transport:'process',cwd:args.get('--cwd'),startedAt:now,updatedAt:now,finishedAt:now,turns:1,toolCalls:0,text:'LOCAL',warnings:['worker fixture warning'],usage:{input:0,output:0,cacheRead:0,cacheWrite:0,cost:0}}));`);
  const placementConfigPath = path.join(profile, "fabric.json");
  if (live) fs.writeFileSync(placementConfigPath, JSON.stringify({ agents: { placement: raw } }));
  const manager = new AgentManager(root, config, { workerPath: worker, runRoot: path.join(root, "runs"), ...(resolveInheritedSessionPins ? { resolveInheritedSessionPins } : {}), ...(live ? { placementConfigPath } : {}) }); managers.push(manager);
  return { root, profile, results, raw, config, manager, launcher };
};
const launch = (f: ReturnType<typeof fixture>, task: string, timeoutMs = 5_000): AgentTransportLaunch => {
  const dir = path.join(f.root, "direct"); fs.mkdirSync(dir, {recursive:true});
  fs.writeFileSync(path.join(dir,"task.txt"),task);
  return { id: "direct-id", name: "direct", cwd: f.root, workerPath: "unused", workerArguments: ["--task-file",path.join(dir,"task.txt"),"--status-file",path.join(dir,"status.json"),"--log-file",path.join(dir,"events.jsonl"),"--timeout-ms",String(timeoutMs),"--model","test/model","--thinking","high"] };
};

describe("host process task placement", () => {
  it("keeps absent/default placement local and parses strict argv templates", () => {
    expect(normalizeFabricConfig({}).agents.placement).toBeUndefined();
    const f = fixture();
    expect(normalizeFabricConfig({agents:{placement:{...f.raw,default:undefined}}}).agents.placement?.default).toBe("local");
    expect(f.config.placement).toMatchObject({default:"remote",localFallback:"allow",capabilities:[],pollIntervalMs:10});
    expect(normalizeFabricConfig({agents:{placement:{...f.raw,localFallback:"refuse"}}}).agents.placement?.localFallback).toBe("refuse");
    for (const change of [{command:"shell string"},{default:"auto"},{command:["{typo}"]},{cancelCommand:[]},{resultDirectory:undefined},{resultDirectory:"relative/{id}"},{pollIntervalMs:0},{capabilities:[1]},{sshAliases:[]},{sshAliases:{ryzen3:"-oProxyCommand=bad"}},{command:["fake","{sshAlias}"]},{resultCommand:["fake","{sshAlias}"],resultDirectory:undefined}]) {
      expect(() => normalizeFabricConfig({agents:{placement:{...f.raw,...change}}})).toThrow();
    }
    for (const localFallback of ["deny", true]) expect(() => normalizeFabricConfig({agents:{placement:{...f.raw,localFallback}}})).toThrow("Invalid agents.placement.localFallback");
  });
  it("defaults the picker budget to min(commandTimeoutMs, 20000) and accepts independent bounds", () => {
    const f = fixture();
    const normalize = (change: Record<string, unknown>) => normalizeFabricConfig({ agents: { placement: { ...f.raw, ...change } } }).agents.placement!;
    expect(normalize({ commandTimeoutMs: undefined }).pickerTimeoutMs).toBe(20_000);
    expect(normalize({ commandTimeoutMs: 8_000 }).pickerTimeoutMs).toBe(8_000);
    expect(normalize({ commandTimeoutMs: 120_000 }).pickerTimeoutMs).toBe(20_000);
    for (const pickerTimeoutMs of [100, 120_000]) {
      expect(normalize({ commandTimeoutMs: 1_000, pickerTimeoutMs }).pickerTimeoutMs).toBe(pickerTimeoutMs);
    }
  });
  it.each([99, 120_001, 100.5, -1, 0, NaN, Infinity, "20000", null, true, [], {}].map(pickerTimeoutMs => ({ pickerTimeoutMs })))("rejects invalid pickerTimeoutMs $pickerTimeoutMs", ({ pickerTimeoutMs }) => {
    const f = fixture();
    expect(() => normalizeFabricConfig({ agents: { placement: { ...f.raw, pickerTimeoutMs } } })).toThrow("Invalid agents.placement.pickerTimeoutMs");
  });
  it.each(["local", "LOCAL", " local ", "local,compute", "compute LOCAL", "ＬＯＣＡＬ", "local\u0085compute"])("refuses reserved %s as a launcher capability with a typed error", capability => {
    const f = fixture();
    const invalid = () => normalizeFabricConfig({ agents: { placement: { ...f.raw, capabilities: ["compute", capability] } } });
    expect(invalid).toThrow(AgentInputError);
    try { invalid(); } catch (error) {
      expect(error).toMatchObject({ code: "FABRIC_AGENT_INPUT_ERROR", field: "agents.placement.capabilities", launchOutcome: "unlaunched" });
    }
  });
  it.each((["spawn", "run"] as const).flatMap(method => ["local", "LOCAL", " local ", "local,compute", "compute LOCAL", "ＬＯＣＡＬ", "local\u0085compute"].map(need => ({ method, need }))))("pins $method with needs $need to Main even if remote policy claims local", async ({ method, need }) => {
    const f = fixture();
    // Defensive against a programmatically supplied or previously accepted policy.
    f.config.placement.capabilities = ["compute", need];
    const request = { task: "must stay here", transport: "process" as const, needs: ["compute", need] };
    const result = method === "run" ? await f.manager.run(request) : await f.manager.wait((await f.manager.spawn(request)).id);
    expect(result).toMatchObject({ text: "LOCAL", transport: "process" });
    expect(result.warnings).toEqual(["worker fixture warning"]);
    const events = fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(event => event.type.startsWith("placement."))).toEqual([expect.objectContaining({ type: "placement.local", reason: "reserved need: local pins to the Main host", needs: ["compute", "local"] })]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each(["spawn", "run"] as const)("passes repeated literal target-only inputs through %s before the prompt separator", async method => {
    const f = fixture(true);
    const requires = [path.join(f.root, "target-only", "first file"), path.join(f.root, "target-only", "{host} ' ; $(literal) second")];
    expect(requires.every(file => !fs.existsSync(file))).toBe(true);
    const request = { task: "inputs", transport: "process" as const, requires, model: "test/model", thinking: "high" as const };
    const result = method === "run" ? await f.manager.run(request) : await f.manager.wait((await f.manager.spawn(request)).id);
    expect(result).toMatchObject({ status: "completed", text: "REMOTE: inputs" });
    expect(JSON.parse(fs.readFileSync(path.join(f.results, result.id, "argv.json"), "utf8"))).toEqual(["--host", "auto", "--minutes", "1", "--cwd", f.root, "--model", "test/model", "--thinking", "high", "--require", requires[0], "--require", requires[1], "--", "inputs"]);
    expect(JSON.parse(fs.readFileSync(path.join(f.results, result.id, "poll-argv.json"), "utf8"))).toEqual([]);
  });
  it("carries the admitted class pin and receipt through remote placement, and refuses a launcher that drops the pin", async () => {
    const f = fixture(true);
    const row = { allowed: [{ model: "test/model", provider_family: "openai", thinking: "high" }],
      class: "task-normal", reviewer_provider_differs_from_writer: false, v1_roles: [], v2_points: [],
      workload: { id: "test", text: "Remote placement test" } };
    const floors = { "cliproxyapi-anthropic/claude-haiku-*": "xhigh", "cliproxyapi/gpt-6-luna": "xhigh" };
    const body = { exceptions: [], floors, rows: [row], version: 1 };
    const sha256 = createHash("sha256").update(JSON.stringify(body)).digest("hex");
    const tablePath = path.join(f.profile, "model-policy.json");
    fs.writeFileSync(tablePath, JSON.stringify({ ...body, sha256 }));
    f.config.modelPolicy = { ...f.config.modelPolicy, classTablePath: tablePath };
    const request = { task: "placed class", model: "test/model", thinking: "high", policyClass: "task-normal" } as const;
    const result = await f.manager.run(request);
    expect(result).toMatchObject({ status: "completed", text: "REMOTE: placed class", modelPolicy: {
      policyVersion: 1, policySha256: sha256, class: "task-normal", row,
    } });
    expect(JSON.parse(fs.readFileSync(path.join(f.results, result.id, "argv.json"), "utf8")))
      .toEqual(expect.arrayContaining(["--model", "test/model", "--thinking", "high"]));
    const effort = f.config.placement.command.indexOf("{thinking}");
    f.config.placement.command.splice(effort - 1, 2);
    await expect(f.manager.run(request)).rejects.toThrow("Remote placement requires {thinking}");
    expect(fs.readdirSync(f.results)).toEqual([result.id]);
  });
  it("matches NFKC and Unicode-White_Space canonicalized compound capabilities and needs", async () => {
    const f = fixture();
    f.config.placement.capabilities = ["ＣＯＭＰＵＴＥ\u0085ＣＯＲＰＵＳ"];
    expect(await f.manager.run({ task: "canonical", needs: ["ｃｏｍｐｕｔｅ\u0085ｃｏｒｐｕｓ", "COMPUTE"] })).toMatchObject({ status: "completed", text: "REMOTE: canonical" });
    expect(normalizeFabricConfig({ agents: { placement: { ...f.raw, capabilities: ["ＣＯＭＰＵＴＥ\u0085ＣＯＲＰＵＳ", "compute"] } } }).agents.placement?.capabilities).toEqual(["compute", "corpus"]);
  });
  it.each(["compute/slash", "ＣＯＭＰＵＴＥ／ＦＡＳＴ"])("rejects capability token %s outside the ASCII grammar", token => {
    const f = fixture();
    expect(() => normalizeFabricConfig({ agents: { placement: { ...f.raw, capabilities: [token] } } })).toThrow(AgentInputError);
    expect(() => normalizeAgentRunRequest({ task: "x", needs: [token] }, { runner: "pi", timeoutMs: 1_000 })).toThrow(AgentInputError);
  });
  it("snapshots required paths before asynchronous spawn preparation", async () => {
    const f = fixture();
    const original = path.join(f.root, "target-only");
    const requires = [original];
    const pending = f.manager.spawn({ task: "snapshot", requires });
    requires[0] = "relative-mutated";
    const h = await pending;
    expect((await f.manager.wait(h.id)).text).toBe("REMOTE: snapshot");
    const argv = JSON.parse(fs.readFileSync(path.join(f.results, h.id, "argv.json"), "utf8"));
    expect(argv.slice(argv.indexOf("--require"), argv.indexOf("--"))).toEqual(["--require", original]);
  });
  it.each(["absent", "default-local", "needs-local", "unmet-need", "unsupported"] as const)("refuses missing inputs before a %s local worker starts", async policy => {
    const f = fixture();
    const manager = policy === "absent" ? new AgentManager(f.root, DEFAULT_FABRIC_CONFIG.agents, { workerPath: path.join(f.root, "local.mjs"), runRoot: path.join(f.root, "local-runs") }) : f.manager;
    if (policy === "absent") managers.push(manager);
    if (policy === "default-local") f.config.placement.default = "local";
    const start = vi.spyOn(processUtils, "spawnDetached");
    const missing = path.join(f.root, "missing-input");
    const pending = manager.spawn({ task: "must not start", requires: [missing], ...(policy === "needs-local" ? { needs: ["local"] } : {}), ...(policy === "unmet-need" ? { needs: ["unknown"] } : {}), ...(policy === "unsupported" ? { tools: ["read"] } : {}) });
    await expect(pending).rejects.toBeInstanceOf(AgentInputError);
    await expect(pending).rejects.toMatchObject({ code: "FABRIC_AGENT_INPUT_ERROR", field: "requires", launchOutcome: "unlaunched" });
    expect(start).not.toHaveBeenCalled();
    expect(fs.existsSync(f.results)).toBe(false);
    expect(manager.list()).toEqual([]);
  });
  it("refuses missing inputs through local agents.run before worker start", async () => {
    const f = fixture(); const start = vi.spyOn(processUtils, "spawnDetached");
    await expect(f.manager.run({ task: "must not run", needs: ["local"], requires: [path.join(f.root, "missing")] })).rejects.toMatchObject({ name: "RequiredInputMissingError", code: "FABRIC_AGENT_INPUT_ERROR", field: "requires", launchOutcome: "unlaunched" });
    expect(start).not.toHaveBeenCalled(); expect(fs.existsSync(f.results)).toBe(false);
  });
  it("accepts existing local files and directories on agents.run", async () => {
    const f = fixture();
    const file = path.join(f.root, "required file"); fs.writeFileSync(file, "fixture");
    expect(await f.manager.run({ task: "local inputs", needs: ["local"], requires: [file, f.root] })).toMatchObject({ status: "completed", text: "LOCAL" });
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each(["spawn", "run"] as const)("rejects relative requires through %s before any launcher or worker", async method => {
    const f = fixture(); const start = vi.spyOn(processUtils, "spawnDetached");
    await expect(f.manager[method]({ task: "invalid", requires: ["relative/path"] })).rejects.toBeInstanceOf(AgentInputError);
    expect(start).not.toHaveBeenCalled(); expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each([TmuxTransport, ScreenTransport, LocaltermTransport, HerdrTransport])("rejects requires with a typed error for unsupported local %s", async Transport => {
    const f = fixture();
    const adapter = new Transport();
    const start = vi.spyOn(Transport.prototype, "launch");
    const file = path.join(f.root, "existing-input"); fs.writeFileSync(file, "fixture");
    for (const method of ["spawn", "run"] as const) {
      for (const requires of [[f.root, path.join(f.root, "missing-input")], [file, f.root]]) {
        const refused = f.manager[method]({ task: "must not launch", transport: adapter.kind, requires });
        await expect(refused).rejects.toMatchObject({ code: "FABRIC_AGENT_INPUT_ERROR", field: "requires", launchOutcome: "unlaunched" });
        await expect(refused).rejects.toThrow(`disabled transport ${adapter.kind}`);
      }
    }
    // The configured default is subject to the same admission check.
    f.config.transport = adapter.kind;
    await expect(f.manager.spawn({ task: "configured transport", requires: [file] })).rejects.toBeInstanceOf(AgentInputError);
    expect(start).not.toHaveBeenCalled();
    expect(f.manager.list()).toEqual([]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it("does not allow a workspace to override host placement", () => {
    const f=fixture(); fs.mkdirSync(path.join(f.root,".pi"));
    fs.writeFileSync(path.join(f.profile,"fabric.json"), JSON.stringify({agents:{placement:f.raw}}));
    fs.writeFileSync(path.join(f.root,".pi/fabric.json"), JSON.stringify({agents:{placement:{...f.raw,default:"local",capabilities:["github-write"]}}}));
    expect(loadFabricConfig({cwd:f.root,agentDir:f.profile,projectTrusted:true}).agents.placement).toEqual(f.config.placement);
  });
  it("keeps an existing local-only cwd on the Main host before considering remote placement", async () => {
    const f = fixture();
    const localRoot = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-placement-local-cwd-")); roots.push(localRoot);
    const cwd = path.join(localRoot, "scratch"); fs.mkdirSync(cwd);
    expect(fs.existsSync(cwd)).toBe(true);
    const handle = await f.manager.spawn({ task: "local scratch", cwd, transport: "process" });
    const result = await f.manager.wait(handle.id);
    expect(handle.warnings ?? []).not.toContainEqual(expect.stringMatching(/^placement:/));
    expect(result).toMatchObject({ status: "completed", text: "LOCAL", cwd: fs.realpathSync(cwd) });
    expect(result.warnings).toContain("worker fixture warning");
    expect(result.warnings).not.toContainEqual(expect.stringMatching(/^placement:/));
    const events = fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(line => line.type.startsWith("placement."))).toEqual([expect.objectContaining({ type: "placement.local" })]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it("keeps a task with local-only writableRoots on the Main host before remote placement", async () => {
    const f = fixture();
    const localRoot = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-placement-local-write-")); roots.push(localRoot);
    const result = await f.manager.run({ task: "local writable root", writableRoots: [localRoot], transport: "process" });
    expect(result).toMatchObject({ status: "completed", text: "LOCAL" });
    const events = fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(line => line.type.startsWith("placement."))).toEqual([expect.objectContaining({ type: "placement.local" })]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it("uses changed host placement on the next spawn without stopping a running task", async () => {
    const f = fixture(false, 10_000, undefined, true);
    const first = await f.manager.spawn({ task: "pending", transport: "process" });
    const nextResults = path.join(f.root, "new-results");
    const next = {
      ...f.raw,
      command: f.raw.command.map(entry => entry === f.results ? nextResults : entry),
      resultDirectory: path.join(nextResults, "{id}"),
      cancelCommand: f.raw.cancelCommand.map(entry => entry === f.results ? nextResults : entry),
      capabilities: ["compute"],
    };
    // A conflicting workspace edit is still never placement authority.
    fs.mkdirSync(path.join(f.root, ".pi"));
    fs.writeFileSync(path.join(f.root, ".pi/fabric.json"), JSON.stringify({ agents: { placement: { ...next, default: "local" } } }));
    fs.writeFileSync(path.join(f.profile, "fabric.json"), JSON.stringify({ agents: { placement: next } }));
    const second = await f.manager.spawn({ task: "new policy", transport: "process", needs: ["compute"] });
    expect(await f.manager.wait(second.id)).toMatchObject({ status: "completed", text: "REMOTE: new policy" });
    expect(fs.existsSync(path.join(nextResults, second.id, "argv.json"))).toBe(true);
    expect(fs.existsSync(path.join(f.results, second.id))).toBe(false);
    await expect(f.manager.wait(first.id, { timeoutMs: 30 })).rejects.toThrow("still running");
    expect(fs.existsSync(path.join(f.results, first.id, "cancelled"))).toBe(false);
    // Original receipt path remains authoritative for the already-admitted task.
    fs.writeFileSync(path.join(f.results, first.id, "result.md"), "ORIGINAL TASK COMPLETED");
    fs.writeFileSync(path.join(f.results, first.id, "rc"), "0");
    expect(await f.manager.wait(first.id)).toMatchObject({ status: "completed", text: "ORIGINAL TASK COMPLETED" });
    fs.writeFileSync(path.join(f.profile, "fabric.json"), JSON.stringify({ agents: { placement: { ...next, default: "local" } } }));
    expect((await f.manager.run({ task: "local policy", transport: "process" })).text).toBe("LOCAL");
  });
  it("caches unchanged host placement and handles atomic replacement, invalid edits, removal and recreation", () => {
    const f = fixture();
    const file = path.join(f.profile, "fabric.json");
    const read = liveAgentPlacement(file, f.config.placement);
    expect(read()).toBeUndefined();
    fs.writeFileSync(file, JSON.stringify({ agents: { placement: f.raw } }));
    const accepted = read()!;
    expect(accepted.default).toBe("remote");
    const readFile = vi.spyOn(fs, "readFileSync");
    expect(read()).toBe(accepted);
    expect(readFile).not.toHaveBeenCalled();
    // Replacing the inode must invalidate even with a preserved mtime and size.
    const replacement = `${file}.tmp`;
    const stat = fs.statSync(file);
    fs.writeFileSync(replacement, JSON.stringify({ agents: { placement: { ...f.raw, default: "local" } } }) + " ");
    fs.utimesSync(replacement, stat.atime, stat.mtime);
    fs.renameSync(replacement, file);
    expect(read()?.default).toBe("local");
    const local = read();
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    for (const invalid of ['{"agents":', JSON.stringify({ agents: { placement: { ...f.raw, command: [] } } })]) {
      fs.writeFileSync(file, invalid);
      expect(read()).toBe(local);
      expect(read()).toBe(local);
      expect(fs.readFileSync(file, "utf8")).toBe(invalid);
    }
    expect(warn).toHaveBeenCalledTimes(2);
    fs.writeFileSync(file, JSON.stringify({ agents: { placement: f.raw } }));
    expect(read()?.default).toBe("remote");
    fs.writeFileSync(file, "{}");
    expect(read()).toBeUndefined();
    fs.unlinkSync(file);
    expect(read()).toBeUndefined();
    fs.writeFileSync(file, JSON.stringify({ agents: { placement: f.raw } }));
    expect(read()?.default).toBe("remote");
  });
  it("registers needs on run/spawn and rejects malformed declarations", () => {
    const defaults={runner:"pi" as const,timeoutMs:1000};
    expect(normalizeAgentRunRequest({task:"x",needs:["corpus"]},defaults).needs).toEqual(["corpus"]);
    for(const needs of ["corpus",[1],[""]]) expect(()=>normalizeAgentRunRequest({task:"x",needs},defaults)).toThrow("needs");
    for (const name of ["run","spawn"]) expect((AGENTS_ACTION_DESCRIPTORS.find(d=>d.name===name)!.inputSchema as {properties:Record<string,unknown>}).properties.needs).toBeDefined();
  });
  // Keep reason: placement tests call the manager directly; only this covers public request normalization of source.
  it("registers source none on run/spawn and rejects other sources", () => {
    const defaults = { runner: "pi" as const, timeoutMs: 1000 };
    expect(normalizeAgentRunRequest({ task: "x", source: "none" }, defaults).source).toBe("none");
    expect(normalizeAgentRunRequest({ task: "x" }, defaults)).not.toHaveProperty("source");
    for (const source of ["cwd", "", true, null]) expect(() => normalizeAgentRunRequest({ task: "x", source }, defaults)).toThrow(AgentInputError);
    for (const name of ["run", "spawn"]) expect((AGENTS_ACTION_DESCRIPTORS.find(d => d.name === name)!.inputSchema as { properties: Record<string, unknown> }).properties.source).toMatchObject({ enum: ["none"] });
  });
  // A task that needs none of its cwd's files is placed from any cwd: the launcher gets no --src arguments.
  it.each(((["non-git", "home", "git"] as const).flatMap(kind => (["allow", "refuse"] as const).flatMap(localFallback =>
    (["spawn", "run"] as const).map(method => ({ kind, localFallback, method }))))))("ships no source for a $kind cwd through $method with source none (localFallback $localFallback)", async ({ kind, localFallback, method }) => {
    const f = fixture();
    f.config.placement.localFallback = localFallback;
    f.config.placement.sharedMounts = [];
    f.config.placement.command = f.config.placement.command.map(entry => entry === "--cwd" ? "--src" : entry);
    if (kind === "home") vi.spyOn(os, "homedir").mockReturnValue(f.root);
    if (kind === "git") execFileSync("git", ["init", "--quiet", f.root]);
    const start = vi.spyOn(processUtils, "spawnDetached");
    const request = { task: "no source", cwd: f.root, source: "none" as const, transport: "process" as const, model: "test/model", thinking: "high" as const };
    const result = method === "run" ? await f.manager.run(request) : await f.manager.wait((await f.manager.spawn(request)).id);
    expect(result).toMatchObject({ status: "completed", text: "REMOTE: no source" });
    expect(JSON.parse(fs.readFileSync(path.join(f.results, result.id, "argv.json"), "utf8"))).toEqual(["--host", "auto", "--minutes", "1", "--model", "test/model", "--thinking", "high", "--", "no source"]);
    expect(start).not.toHaveBeenCalled();
  });
  it.each(["github-write","corpus","mac","ryzen1-service","unknown"])("keeps unmet %s local with a public warning and exactly one audit line", async need => {
    const f=fixture(); const h=await f.manager.spawn({task:"x",transport:"process",needs:[need]});
    const warning = `placement: using local worker: unmet needs: ${need}`;
    expect(h.warnings).toEqual([warning]);
    expect(await f.manager.wait(h.id)).toMatchObject({ text: "LOCAL", warnings: ["worker fixture warning", warning] });
    const lines=fs.readFileSync(path.join(f.manager.runDirectory(h.id)!,"events.jsonl"),"utf8").trim().split("\n").map(line=>JSON.parse(line)).filter(line=>line.type==="placement.local");
    expect(lines).toEqual([expect.objectContaining({reason:`unmet needs: ${need}`,needs:[need]})]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  // Keep reason: recorded catch — fixed local requirements were reported as remote fallbacks.
  it.each([
    "NATS task custody and host credentials require the owning host's native worker",
    "explicit or inherited write policy requires the local worker; one-shot placement cannot forward confinement",
    "Claude exception reason requires the local worker",
    "not a Main task spawn",
    "actor, routed, or inherited session requires the local worker",
    "inherited account pins require the local worker",
    "extensions disabled require the local worker",
    "requested worker features cannot be preserved by one-shot placement",
  ].flatMap(placementLocalReason =>
    ["plain", "timeout", "unmet-needs+timeout", "default-local+unmet-needs+timeout"].map(policy => ({ placementLocalReason, policy })),
  ))("keeps fixed reason $placementLocalReason audit-only with $policy", async ({ placementLocalReason, policy }) => {
    const f = fixture();
    const request = launch(f, "fixed local requirement", policy === "plain" ? 5_000 : DEFAULT_FABRIC_CONFIG.agents.timeoutMs);
    request.workerPath = path.join(f.root, "local.mjs");
    request.placementLocalReason = placementLocalReason;
    if (policy.includes("unmet-needs")) request.needs = ["github"];
    if (policy.startsWith("default-local")) f.config.placement.default = "local";
    const handle = await new ProcessTransport(undefined, f.config.placement).launch(request);
    await handle.waitForClose?.();
    expect(handle.warnings).toBeUndefined();
    expect(JSON.parse(fs.readFileSync(path.join(f.root, "direct/status.json"), "utf8"))).toMatchObject({ text: "LOCAL", warnings: ["worker fixture warning"] });
    const reason = policy.startsWith("default-local") ? "placement default is local"
      : request.needs ? "unmet needs: github" : placementLocalReason;
    const events = fs.readFileSync(path.join(f.root, "direct/events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(event => event.type.startsWith("placement."))).toEqual([
      expect.objectContaining({ type: "placement.local", reason, needs: request.needs ?? [] }),
    ]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each(["unmet-needs", "timeout"])("keeps an actor flag launch audit-only despite %s", async policy => {
    const f = fixture();
    const request = launch(f, "actor", DEFAULT_FABRIC_CONFIG.agents.timeoutMs);
    request.workerPath = path.join(f.root, "local.mjs");
    request.workerArguments.push("--actor-id", "actor-probe");
    if (policy === "unmet-needs") request.needs = ["github"];
    else request.placementLocalReason = "launcher supports at most 240 minutes";
    const handle = await new ProcessTransport(undefined, f.config.placement).launch(request);
    await handle.waitForClose?.();
    expect(handle.warnings).toBeUndefined();
    expect(JSON.parse(fs.readFileSync(path.join(f.root, "direct/status.json"), "utf8"))).toMatchObject({ text: "LOCAL", warnings: ["worker fixture warning"] });
    const events = fs.readFileSync(path.join(f.root, "direct/events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(event => event.type.startsWith("placement."))).toEqual([
      expect.objectContaining({ type: "placement.local", reason: policy === "unmet-needs" ? "unmet needs: github" : "launcher supports at most 240 minutes" }),
    ]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each(["default-local", "needs-local"])("keeps %s silent with unmet needs and the default timeout", async policy => {
    const f = fixture(false, DEFAULT_FABRIC_CONFIG.agents.timeoutMs);
    if (policy === "default-local") f.config.placement.default = "local";
    const handle = await f.manager.spawn({ task: "local policy", needs: ["github", ...(policy === "needs-local" ? ["local"] : [])] });
    expect(handle.warnings).toBeUndefined();
    expect(await f.manager.wait(handle.id)).toMatchObject({ text: "LOCAL", warnings: ["worker fixture warning"] });
    const events = fs.readFileSync(path.join(f.manager.runDirectory(handle.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(event => event.type.startsWith("placement."))).toEqual([
      expect.objectContaining({ type: "placement.local", reason: policy === "needs-local" ? "reserved need: local pins to the Main host" : "placement default is local" }),
    ]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it("sends a task without needs to a configured picker host without a local fallback warning", async () => {
    const f = fixture(false, 240 * 60_000);
    const picker = path.join(f.root, "picker.mjs"); fs.writeFileSync(picker, "console.log('ryzen2');");
    f.config.placement.pickerCommand = [process.execPath, picker];
    f.config.placement.sshAliases = { ryzen2: "ryzen2-agent" };
    // Host selection remains real; leave input admission to the fixture launcher.
    vi.stubEnv("SMARTY_ALPHA", "1");
    const start = vi.spyOn(processUtils, "spawnDetached");
    const handle = await f.manager.spawn({ task: "ordinary task" });
    expect(handle.sessionId).toBe(`placement:${handle.id}`);
    expect(handle.warnings).toBeUndefined();
    const result = await f.manager.wait(handle.id);
    expect(result).toMatchObject({ status: "completed", text: "REMOTE: ordinary task" });
    expect(result.warnings).toEqual(["Remote one-shot placement: no streaming, controls, tool telemetry, or usage accounting."]);
    const argv = JSON.parse(fs.readFileSync(path.join(f.results, handle.id, "argv.json"), "utf8"));
    expect(argv.slice(0, 2)).toEqual(["--host", "ryzen2"]);
    expect(argv[argv.indexOf("--minutes") + 1]).toBe("240");
    expect(start).not.toHaveBeenCalled();
  });
  it("keeps the package's 24-hour default timeout local with an actionable warning", async () => {
    const f = fixture(false, DEFAULT_FABRIC_CONFIG.agents.timeoutMs);
    const warning = "placement: using local worker: launcher supports at most 240 minutes";
    const handle = await f.manager.spawn({ task: "unconfigured timeout", transport: "process" });
    expect(handle.warnings).toEqual([warning]);
    expect(await f.manager.wait(handle.id)).toMatchObject({ text: "LOCAL", warnings: ["worker fixture warning", warning] });
    expect(fs.existsSync(f.results)).toBe(false);
  });
  // Keep reason: failure path — unavailable work host; recorded requirement smarty-dev#4605.
  // Exercise the actual public manager boundary, not just transport metadata or audit events.
  it.each((["spawn", "run"] as const).flatMap(method =>
    ["missing", "empty", "nonzero", "malformed"].map(kind => ({ method, kind })),
  ))("exposes $kind picker fallback on the $method handle and terminal result", async ({ method, kind }) => {
    const f = fixture();
    const picker = path.join(f.root, "picker.mjs");
    fs.writeFileSync(picker, kind === "empty" ? "" : kind === "nonzero" ? "process.exit(3);" : "console.log('not a host');");
    f.config.placement.pickerCommand = kind === "missing" ? [path.join(f.root, "absent-picker")] : [process.execPath, picker];
    const onSpawned = vi.fn();
    const request = { task: "picker fallback", transport: "process" as const };
    const handle = method === "spawn" ? await f.manager.spawn(request) : undefined;
    const result = handle ? await f.manager.wait(handle.id) : await f.manager.run(request, undefined, onSpawned);
    const warning = expect.stringContaining("placement: using local worker: placement-picker-local:");
    expect(handle ?? onSpawned.mock.calls[0]?.[0]).toMatchObject({ warnings: [warning] });
    expect(result).toMatchObject({ status: "completed", text: "LOCAL", warnings: ["worker fixture warning", warning] });
    const events = fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    const local = events.filter(event => event.type === "placement.local");
    expect(local).toHaveLength(1);
    expect(result.warnings).toContain(`placement: using local worker: ${local[0].reason}`);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each([false,true])("preserves argv and maps spawn/wait results (command polling=%s)", async pollCommand => {
    const f=fixture(pollCommand); f.config.placement.capabilities=["compute"];
    const task="quoted ' task; $(not-a-shell)\nsecond line";
    const h=await f.manager.spawn({task,transport:"process",needs:["compute"],model:"test/model",thinking:"high"});
    const result=await f.manager.wait(h.id);
    expect(result).toMatchObject({status:"completed",text:`REMOTE: ${task}`,exitCode:0});
    expect(JSON.parse(fs.readFileSync(path.join(f.results,h.id,"argv.json"),"utf8"))).toEqual(["--host","auto","--minutes","1","--cwd",f.root,"--model","test/model","--thinking","high","--",task]);
  });
  // Keep reason: real catch — non-shared Git cwd incorrectly pinned --src spawns to Main.
  it.each((["spawn", "run"] as const).flatMap(method =>
    ["shared", "non-shared", "caller-tmp"].map(location => ({ method, location })),
  ))("ships a $location Git source cwd through $method with --src", async ({ method, location }) => {
    const f = fixture();
    const cwd = location === "caller-tmp" ? path.join(f.root, "caller-tmp", "source") : f.root;
    fs.mkdirSync(cwd, { recursive: true });
    execFileSync("git", ["init", "--quiet", cwd]);
    if (location !== "shared") f.config.placement.sharedMounts = [];
    f.config.placement.command = f.config.placement.command.map(entry => entry === "--cwd" ? "--src" : entry);
    const request = { task: "source packet", cwd, transport: "process" as const, model: "test/model", thinking: "high" as const };
    const result = method === "run" ? await f.manager.run(request) : await f.manager.wait((await f.manager.spawn(request)).id);
    expect(result).toMatchObject({ status: "completed", text: "REMOTE: source packet" });
    const argv = JSON.parse(fs.readFileSync(path.join(f.results, result.id, "argv.json"), "utf8"));
    expect(argv).toEqual(["--host", "auto", "--minutes", "1", "--src", cwd, "--model", "test/model", "--thinking", "high", "--", "source packet"]);
    const events = fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(event => event.type.startsWith("placement."))).toEqual([
      expect.objectContaining({ type: "placement.remote" }),
      expect.objectContaining({ type: "placement.result", status: "completed" }),
    ]);
  });
  it("keeps a non-shared Git cwd local without --src", async () => {
    const f = fixture(); execFileSync("git", ["init", "--quiet", f.root]);
    f.config.placement.sharedMounts = [];
    const result = await f.manager.run({ task: "target cwd only", transport: "process" });
    expect(result).toMatchObject({ status: "completed", text: "LOCAL", warnings: ["worker fixture warning"] });
    const events = fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(event => event.type.startsWith("placement."))).toEqual([
      expect.objectContaining({ type: "placement.local", reason: `caller-local cwd requires the local worker: ${f.root}` }),
    ]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each([
    { policy: "needs-local", reason: "reserved need: local pins to the Main host" },
    { policy: "default-local", reason: "placement default is local" },
    { policy: "unmet-need", reason: "unmet needs: github" },
    { policy: "probe-failed", reason: "placement-probe-failed:" },
  ])("preserves $policy for non-shared Git --src launches", async ({ policy, reason }) => {
    const f = fixture(); execFileSync("git", ["init", "--quiet", f.root]);
    f.config.placement.sharedMounts = [];
    f.config.placement.command = f.config.placement.command.map(entry => entry === "--cwd" ? "--src" : entry);
    if (policy === "default-local") f.config.placement.default = "local";
    if (policy === "probe-failed") f.config.placement.command[0] = path.join(f.root, "missing");
    const needs = policy === "needs-local" ? ["local"] : policy === "unmet-need" ? ["github"] : undefined;
    const result = await f.manager.wait((await f.manager.spawn({ task: "stay local", transport: "process", ...(needs ? { needs } : {}) })).id);
    expect(result).toMatchObject({ status: "completed", text: "LOCAL" });
    const events = fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(event => event.type.startsWith("placement."))).toEqual([
      expect.objectContaining({ type: "placement.local", reason: policy === "probe-failed" ? expect.stringContaining(reason) : reason }),
    ]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it("resolves Ryzen 3 polling and cancellation through the configured forge alias", async () => {
    const f=fixture(true);
    f.config.placement.sshAliases={ryzen2:"ryzen2-agent",ryzen3:"forge-agent"};
    f.config.placement.resultCommand!.push("{sshAlias}");
    f.config.placement.cancelCommand.push("{sshAlias}");
    const result=await f.manager.run({task:"forge",transport:"process"});
    expect(result).toMatchObject({status:"completed",text:"REMOTE: forge"});
    expect(JSON.parse(fs.readFileSync(path.join(f.results,result.id,"poll-argv.json"),"utf8"))).toEqual(["forge-agent"]);
    const req=launch(f,"forge-pending",5_000); const h=await new ProcessTransport(undefined,f.config.placement).launch(req);
    await h.stop();
    expect(JSON.parse(fs.readFileSync(path.join(f.results,req.id,"cancel-argv.json"),"utf8"))).toEqual(["forge-agent"]);
    expect(h.stopDebt?.()).toBeUndefined();
  });
  it("does not guess an SSH alias or fall back locally after unmapped host acceptance", async () => {
    const f=fixture(true); f.config.placement.sshAliases={ryzen2:"ryzen2-agent"};
    f.config.placement.resultCommand!.push("{sshAlias}");
    const req=launch(f,"forge",5_000);
    await expect(new ProcessTransport(undefined,f.config.placement).launch(req)).rejects.toMatchObject({launchOutcome:"unknown",cleanupPending:true});
    expect(fs.existsSync(path.join(f.results,req.id,"argv.json"))).toBe(true);
    expect(fs.existsSync(path.join(f.results,req.id,"poll-argv.json"))).toBe(false);
  });
  it("maps agents.run failures and never retries the remote launch", async () => {
    const f=fixture(true); const result=await f.manager.run({task:"fail",transport:"process"});
    expect(result).toMatchObject({status:"failed",exitCode:7,text:"REMOTE: fail"});
    expect(result.error).toContain("rc=7");
    expect(fs.readdirSync(f.results)).toEqual([result.id]);
  });
  it("does not treat partial text as completion, and rejects remote controls", async () => {
    const f=fixture(); const h=await f.manager.spawn({task:"pending",transport:"process"});
    expect(()=>f.manager.steer(h.id,"x")).toThrow("Remote placement");
    expect(()=>f.manager.compact(h.id)).toThrow("Remote placement");
    await expect(f.manager.wait(h.id,{timeoutMs:30})).rejects.toThrow("still running");
    fs.writeFileSync(path.join(f.results,h.id,"result.md"),"FINAL"); fs.writeFileSync(path.join(f.results,h.id,"rc"),"0");
    expect((await f.manager.wait(h.id)).text).toBe("FINAL");
  });
  it("preserves confirmed exitCode when the manager deadline cancels placement first", async () => {
    const f=fixture(true);
    const realLaunch=ProcessTransport.prototype.launch;
    vi.spyOn(ProcessTransport.prototype,"launch").mockImplementation(async function(this: ProcessTransport, request) {
      const handle=await realLaunch.call(this,request);
      const statusFile=request.workerArguments[request.workerArguments.indexOf("--status-file")+1]!;
      const {deadline}=JSON.parse(fs.readFileSync(path.join(path.dirname(statusFile),"placement.json"),"utf8"));
      // Expire the manager before its first liveness poll; no startup-time sleep.
      vi.spyOn(Date,"now").mockReturnValue(deadline);
      return handle;
    });
    const h=await f.manager.spawn({task:"pending",transport:"process"});
    expect(await f.manager.wait(h.id)).toMatchObject({status:"timed_out",exitCode:124});
    expect(fs.existsSync(path.join(f.results,h.id,"cancelled"))).toBe(true);
    const events=fs.readFileSync(path.join(f.manager.runDirectory(h.id)!,"events.jsonl"),"utf8").trim().split("\n").map(line=>JSON.parse(line));
    // Transport-owned timeout would report timed_out here, not stopped.
    expect(events).toContainEqual(expect.objectContaining({type:"placement.result",status:"stopped",rc:"124"}));
  });
  it("keeps explicit manager.stop stopped with a confirmed native exitCode 124", async () => {
    const f=fixture(true,60_000); const h=await f.manager.spawn({task:"pending",transport:"process"});
    expect(await f.manager.stop(h.id)).toMatchObject({status:"stopped",exitCode:124});
    expect(await f.manager.wait(h.id)).toMatchObject({status:"stopped",exitCode:124});
    expect(fs.existsSync(path.join(f.results,h.id,"cancelled"))).toBe(true);
    const events=fs.readFileSync(path.join(f.manager.runDirectory(h.id)!,"events.jsonl"),"utf8").trim().split("\n").map(line=>JSON.parse(line));
    expect(events).toContainEqual(expect.objectContaining({type:"placement.result",status:"stopped",rc:"124"}));
  });
  it("bounds broken polling and reports timeout debt without claiming remote exit", async () => {
    const f=fixture(true); f.config.placement.resultCommand=[process.execPath,f.launcher,"bad-poll",f.results,"{id}"];
    const req=launch(f,"pending"); const h=await new ProcessTransport(undefined,f.config.placement).launch(req);
    const { deadline } = JSON.parse(fs.readFileSync(path.join(f.root,"direct/placement.json"),"utf8"));
    // Advance to the recorded deadline, not a sleep with platform-dependent timer/startup jitter.
    vi.spyOn(Date, "now").mockReturnValue(deadline);
    expect(await h.isAlive()).toBe(false);
    const record=JSON.parse(fs.readFileSync(path.join(f.root,"direct/status.json"),"utf8"));
    expect(record.status).toBe("timed_out"); expect(h.lostContact?.()).toContain("exit unconfirmed");
  });
  it.each(["0", "1"])("alpha=%s does not launch or audit remote work when final authority is revoked", async mode => {
    vi.stubEnv("SMARTY_ALPHA", mode);
    const f=fixture(); const req=launch(f,"x"); req.authorize=()=>false;
    await expect(new ProcessTransport(undefined,f.config.placement).launch(req)).rejects.toThrow("authorized");
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it("falls back locally with a public warning and one audit reason when the executable probe fails", async () => {
    const f=fixture(); f.config.placement.command=[path.join(f.root,"missing"),"{id}"];
    const h=await f.manager.spawn({task:"x",transport:"process"});
    const warning = expect.stringContaining("placement: using local worker: placement-probe-failed:");
    expect(h.warnings).toEqual([warning]);
    expect(await f.manager.wait(h.id)).toMatchObject({ text: "LOCAL", warnings: ["worker fixture warning", warning] });
    const events=fs.readFileSync(path.join(f.manager.runDirectory(h.id)!,"events.jsonl"),"utf8").trim().split("\n").map(line=>JSON.parse(line));
    expect(events.filter(line=>line.type==="placement.local")).toEqual([expect.objectContaining({reason:expect.stringContaining("placement-probe-failed:")})]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each(["0", "1"])("alpha=%s does not invent a local retry when an executable disappears after a successful startup probe", async mode => {
    vi.stubEnv("SMARTY_ALPHA", mode);
    const f=fixture(); const launcher=path.join(f.root,process.platform==="win32"?"removed.exe":"removed");
    fs.writeFileSync(launcher,"never execute",{mode:0o700}); f.config.placement.command=[launcher,"{id}"];
    expect(probeAgentPlacement(f.config.placement,f.root).reason).toBeUndefined(); fs.unlinkSync(launcher);
    await expect(f.manager.spawn({task:"x",transport:"process"})).rejects.toThrow("ENOENT");
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each(["home","root","non-git"])("keeps an unshippable %s --src cwd local", async kind => {
    const f=fixture(); f.config.placement.command=f.config.placement.command.map(entry=>entry==="--cwd"?"--src":entry);
    f.config.placement.sharedMounts = [];
    if(kind==="home") vi.spyOn(os, "homedir").mockReturnValue(f.root);
    const cwd = kind === "root" ? path.parse(f.root).root : f.root;
    const h=await f.manager.spawn({task:"x",cwd,transport:"process"});
    expect(h.warnings).toBeUndefined();
    expect(await f.manager.wait(h.id)).toMatchObject({ text: "LOCAL", warnings: ["worker fixture warning"] });
    expect(fs.readFileSync(path.join(f.manager.runDirectory(h.id)!,"events.jsonl"),"utf8")).toContain('"reason":"cwd-not-shippable"');
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each([".local", "huge-cache"])("never invokes the launcher or ships an ignored %s source root", async directory => {
    const f = fixture(); execFileSync("git", ["init", "--quiet", f.root]);
    f.config.placement.sharedMounts = [];
    fs.writeFileSync(path.join(f.root, ".gitignore"), `${directory}/\n`);
    const cwd = path.join(f.root, directory); fs.mkdirSync(cwd);
    const privateFile = path.join(cwd, "private-fixture.txt"); fs.writeFileSync(privateFile, "NONSECRET PRIVATE FIXTURE");
    expect(execFileSync("git", ["-C", cwd, "rev-parse", "--is-inside-work-tree"], { encoding: "utf8" }).trim()).toBe("true");
    expect(() => execFileSync("git", ["-C", cwd, "check-ignore", "-q", "--", cwd])).not.toThrow();
    f.config.placement.command = f.config.placement.command.map(entry => entry === "--cwd" ? "--src" : entry);
    const result = await f.manager.run({ task: "must remain local", cwd, transport: "process" });
    expect(result).toMatchObject({ status: "completed", text: "LOCAL", cwd });
    expect(result.warnings).toContain("worker fixture warning");
    expect(result.warnings).not.toContainEqual(expect.stringMatching(/^placement:/));
    const events = fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(line => line.type.startsWith("placement."))).toEqual([expect.objectContaining({ type: "placement.local", reason: "cwd-not-shippable" })]);
    expect(fs.existsSync(f.results)).toBe(false); // The fake launcher creates this on any invocation.
    expect(fs.readFileSync(privateFile, "utf8")).toBe("NONSECRET PRIVATE FIXTURE");
  });
  it.each([
    { code: 128, stdout: "", stderr: "fatal: unable to check ignore rules" },
    { code: 1, killed: true, stdout: "", stderr: "" },
    { code: 1, signal: "SIGKILL", stdout: "", stderr: "" },
    { code: 1, stdout: "", stderr: "unexpected diagnostic" },
    { code: "ENOENT", stdout: "", stderr: "" },
    {},
  ])("keeps failed or indeterminate ignore checks local (%j)", async failure => {
    const f = fixture();
    f.config.placement.command = f.config.placement.command.map(entry => entry === "--cwd" ? "--src" : entry);
    const query = vi.spyOn(processUtils, "executeFile").mockResolvedValueOnce({ stdout: "true\n", stderr: "" }).mockRejectedValueOnce(Object.assign(new Error("ignore check failed"), failure));
    const result = await f.manager.run({ task: "must remain local", transport: "process" });
    expect(result).toMatchObject({ text: "LOCAL", warnings: ["worker fixture warning"] });
    expect(query).toHaveBeenNthCalledWith(2, "git", ["-C", fs.realpathSync(f.root), "check-ignore", "-q", "--", fs.realpathSync(f.root)], expect.objectContaining({ killSignal: "SIGKILL" }));
    const events = fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events.filter(line => line.type.startsWith("placement."))).toEqual([expect.objectContaining({ type: "placement.local", reason: "cwd-not-shippable" })]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each(["request", "parent"] as const)("keeps %s account pins local and forwards the resolved snapshot", async source => {
    const pins = [{ pool: "anthropic", accountId: "explicit-work", label: "Work" }];
    const resolver = vi.fn(() => source === "parent" ? pins : undefined);
    const f = fixture(false, 1_000, resolver);
    const worker = path.join(f.root, "local.mjs");
    fs.appendFileSync(worker, `fs.writeFileSync(${JSON.stringify(path.join(f.root, "worker-argv.json"))}, JSON.stringify(Object.fromEntries(args)));`);
    const h = await f.manager.spawn({ task: "pinned", transport: "process", ...(source === "request" ? { inheritedSessionPins: pins } : {}) });
    expect((await f.manager.wait(h.id)).text).toBe("LOCAL");
    const argv = JSON.parse(fs.readFileSync(path.join(f.root, "worker-argv.json"), "utf8"));
    expect(JSON.parse(argv["--inherited-session-pins"])).toEqual(pins);
    expect(resolver).toHaveBeenCalledTimes(source === "parent" ? 1 : 0);
    const lines = fs.readFileSync(path.join(f.manager.runDirectory(h.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line)).filter(line => line.type === "placement.local");
    expect(lines).toEqual([expect.objectContaining({ reason: "inherited account pins require the local worker" })]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each(["configured", "requested"] as const)("keeps agents.run with %s disabled extensions local using the effective setting", async source => {
    const f = fixture();
    if (source === "configured") f.config.extensions = false;
    const worker = path.join(f.root, "local.mjs");
    fs.appendFileSync(worker, `fs.writeFileSync(${JSON.stringify(path.join(f.root, "worker-argv.json"))}, JSON.stringify(Object.fromEntries(args)));`);
    const result = await f.manager.run({ task: "disabled extensions", transport: "process", ...(source === "requested" ? { extensions: false } : {}) });
    expect(result.text).toBe("LOCAL");
    expect(JSON.parse(fs.readFileSync(path.join(f.root, "worker-argv.json"), "utf8"))["--extensions"]).toBe("false");
    const lines = fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line)).filter(line => line.type === "placement.local");
    expect(lines).toEqual([expect.objectContaining({ reason: "extensions disabled require the local worker" })]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it("allows an explicit extension opt-in to override the disabled host default", async () => {
    const f = fixture(); f.config.extensions = false;
    expect(await f.manager.run({ task: "enabled", extensions: true, transport: "process" })).toMatchObject({ status: "completed", text: "REMOTE: enabled" });
  });
  // Strict remote placement: every local fallback of a remote-default task is a typed, unlaunched refusal.
  it.each((([
    ["non-Git --src cwd", "cwd-not-shippable"],
    ["unmet need", "unmet needs: corpus"],
    ["worker features", "requested worker features cannot be preserved by one-shot placement"],
    ["picker", "placement-picker-local:"],
    ["probe", "placement-probe-failed:"],
    ["24-hour timeout", "launcher supports at most 240 minutes"],
  ] as const).flatMap(([cause, reason]) => (["spawn", "run"] as const).map(method => ({ cause, reason, method })))))("refuses a $cause local fallback through $method when localFallback is refuse", async ({ cause, reason, method }) => {
    const f = fixture(false, cause === "24-hour timeout" ? DEFAULT_FABRIC_CONFIG.agents.timeoutMs : 1_000);
    f.config.placement.localFallback = "refuse";
    if (cause === "non-Git --src cwd") f.config.placement.command = f.config.placement.command.map(entry => entry === "--cwd" ? "--src" : entry);
    if (cause === "picker") f.config.placement.pickerCommand = [path.join(f.root, "absent-picker")];
    if (cause === "probe") f.config.placement.command[0] = path.join(f.root, "missing");
    const start = vi.spyOn(processUtils, "spawnDetached");
    const request = { task: "must not run here", transport: "process" as const,
      ...(cause === "unmet need" ? { needs: ["corpus"] } : {}), ...(cause === "worker features" ? { tools: ["read"] } : {}) };
    const refused = f.manager[method](request);
    await expect(refused).rejects.toBeInstanceOf(AgentInputError);
    await expect(refused).rejects.toMatchObject({ code: "FABRIC_AGENT_INPUT_ERROR", field: "placement", launchOutcome: "unlaunched",
      message: expect.stringContaining(`agents.placement.localFallback "refuse"): ${reason}`) });
    if (cause === "non-Git --src cwd") await expect(refused).rejects.toThrow(`${f.root} is not a shippable Git source: set source: "none" if the task doesn't need this folder, or spawn from a Git work tree.`);
    expect(start).not.toHaveBeenCalled();
    expect(fs.existsSync(f.results)).toBe(false);
    expect(f.manager.list()).toEqual([]);
  });
  // Recorded catch: a queued refusal resolved as a plain failed result, losing the typed error.
  it.each((["spawn", "run"] as const).flatMap(method => (["placement", "requires"] as const).map(field => ({ method, field }))))("rejects a queued $method with the same typed $field refusal as an immediate one", async ({ method, field }) => {
    const f = fixture(false, 10_000); f.config.placement.localFallback = "refuse";
    const manager = new AgentManager(f.root, { ...f.config, maxConcurrent: 1 }, { workerPath: path.join(f.root, "local.mjs"), runRoot: path.join(f.root, "queued-runs") });
    managers.push(manager);
    const start = vi.spyOn(processUtils, "spawnDetached");
    const holder = await manager.spawn({ task: "pending", transport: "process" });
    const missing = path.join(f.root, "missing-input");
    const request = { task: "must not run here", transport: "process" as const, ...(field === "placement" ? { tools: ["read"] } : { needs: ["local"], requires: [missing] }) };
    const queued = method === "spawn" ? await manager.spawn(request) : undefined;
    if (queued) expect(queued.queuePosition).toBe(1);
    const observed = queued ? manager.wait(queued.id) : manager.run(request);
    void observed.catch(() => undefined);
    fs.writeFileSync(path.join(f.results, holder.id, "result.md"), "HELD"); fs.writeFileSync(path.join(f.results, holder.id, "rc"), "0");
    expect(await manager.wait(holder.id)).toMatchObject({ status: "completed", text: "HELD" });
    await expect(observed).rejects.toBeInstanceOf(AgentInputError);
    await expect(observed).rejects.toMatchObject({ code: "FABRIC_AGENT_INPUT_ERROR", field, launchOutcome: "unlaunched",
      message: expect.stringContaining(field === "placement" ? '"refuse"): requested worker features cannot be preserved by one-shot placement; no task started' : `${missing}; path must exist`) });
    expect(start).not.toHaveBeenCalled();
    expect(fs.readdirSync(f.results)).toEqual([holder.id]);
  });
  it("refuses a fixed host incompatibility before any worker when localFallback is refuse", async () => {
    const f = fixture(); f.config.placement.localFallback = "refuse";
    const request = launch(f, "fixed local requirement");
    request.workerPath = path.join(f.root, "local.mjs");
    request.placementLocalReason = "Claude exception reason requires the local worker";
    const start = vi.spyOn(processUtils, "spawnDetached");
    await expect(new ProcessTransport(undefined, f.config.placement).launch(request)).rejects.toThrow("Claude exception reason requires the local worker; no task started");
    expect(start).not.toHaveBeenCalled();
    const events = fs.readFileSync(path.join(f.root, "direct/events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(events).toEqual([expect.objectContaining({ type: "placement.refused", reason: "Claude exception reason requires the local worker" })]);
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it("keeps explicit local needs, actors, durable residency and a local default local when localFallback is refuse", async () => {
    const f = fixture(); f.config.placement.localFallback = "refuse";
    for (const request of [{ task: "needs local", tools: ["read"], needs: ["local"] }, { task: "actor", actorId: "actor-probe" }, { task: "durable", residency: "durable" as const }]) {
      const result = await f.manager.run(request);
      expect(result.text).toBe("LOCAL");
      expect(result.warnings).toContain("worker fixture warning");
      expect(fs.readFileSync(path.join(f.manager.runDirectory(result.id)!, "events.jsonl"), "utf8")).toContain('"type":"placement.local"');
    }
    const request = launch(f, "actor flag");
    request.workerPath = path.join(f.root, "local.mjs");
    request.workerArguments.push("--actor-id", "actor-probe");
    request.needs = ["corpus"];
    await (await new ProcessTransport(undefined, f.config.placement).launch(request)).waitForClose?.();
    expect(JSON.parse(fs.readFileSync(path.join(f.root, "direct/status.json"), "utf8"))).toMatchObject({ text: "LOCAL" });
    f.config.placement.default = "local";
    expect(await f.manager.run({ task: "default local", tools: ["read"] })).toMatchObject({ text: "LOCAL" });
    expect(fs.existsSync(f.results)).toBe(false);
    f.config.placement.default = "remote";
    expect(await f.manager.run({ task: "still remote" })).toMatchObject({ status: "completed", text: "REMOTE: still remote" });
  });
  it("keeps actor and durable requests local with a recorded reason", async () => {
    const f=fixture();
    for(const request of [{task:"actor",actorId:"actor-probe"},{task:"durable",residency:"durable" as const}]) {
      const result=await f.manager.run(request); expect(result.text).toBe("LOCAL");
      expect(result.warnings).toContain("worker fixture warning");
      expect(result.warnings).not.toContainEqual(expect.stringMatching(/^placement:/));
      expect(fs.readFileSync(path.join(f.manager.runDirectory(result.id)!,"events.jsonl"),"utf8")).toContain("placement.local");
    }
    expect(fs.existsSync(f.results)).toBe(false);
  });
  it.each(["0", "1"])("alpha=%s retains unknown remote exit debt rather than claiming cancellation proves exit", async mode => {
    vi.stubEnv("SMARTY_ALPHA", mode);
    const f=fixture(); f.config.placement.cancelCommand=[process.execPath,f.launcher,"unconfirmed",f.results,"{id}"];
    const req=launch(f,"pending"); const h=await new ProcessTransport(undefined,f.config.placement).launch(req);
    await h.stop();
    expect(h.lostContact?.()).toContain("exit unconfirmed");
    expect(h.stopDebt?.()).toBe(h.lostContact?.());
    expect(await h.isAlive()).toBe(false);
    expect(JSON.parse(fs.readFileSync(path.join(f.root,"direct/status.json"),"utf8")).status).toBe("stopped");
  });
  it.each(["0", "1"])("alpha=%s surfaces the launcher's target --require refusal as a typed missing-input error", async mode => {
    vi.stubEnv("SMARTY_ALPHA", mode);
    const f = fixture();
    const missing = path.join(f.root, "target-only", "missing");
    const req = launch(f, "require-refused"); req.requires = [missing];
    const refusal = new ProcessTransport(undefined, f.config.placement).launch(req);
    await expect(refusal).rejects.toBeInstanceOf(RequiredInputMissingError);
    await expect(refusal).rejects.toMatchObject({
      name: "RequiredInputMissingError", code: "FABRIC_AGENT_INPUT_ERROR", field: "requires", launchOutcome: "unlaunched", path: missing, index: 0,
    });
    expect(fs.existsSync(path.join(f.root, "direct", "status.json"))).toBe(false);
  });
  it.each(["0", "1"].flatMap(mode => ["reject", "malformed"].map(task => ({ mode, task }))))("alpha=$mode reports $task launch uncertainty, no local fallback", async ({ mode, task }) => {
    vi.stubEnv("SMARTY_ALPHA", mode);
    const f=fixture(); const start=vi.spyOn(processUtils,"spawnDetached");
    const result=await f.manager.run({task,transport:"process"});
    expect(result.status).toBe("failed"); expect(result.error).toContain("unknown");
    expect(fs.existsSync(path.join(f.manager.runDirectory(result.id)!,"unresolved-worker.json"))).toBe(true);
    expect(result.text).not.toBe("LOCAL");
    expect(result.warnings?.some(warning => warning.startsWith("placement: using local worker:")) ?? false).toBe(false);
    expect(fs.readdirSync(f.results)).toEqual([result.id]);
    expect(start).not.toHaveBeenCalled();
  });
  it("keeps unsupported features and local defaults audit-only despite unmet needs and the default timeout", async () => {
    const f=fixture(false, DEFAULT_FABRIC_CONFIG.agents.timeoutMs);
    for (const request of [{task:"tools",tools:["read"],needs:["github"]},{task:"effort",thinking:"off" as const},{task:"default"}]) {
      if(request.task==="default") f.config.placement.default="local";
      const result=await f.manager.run(request); expect(result).toMatchObject({ text: "LOCAL", warnings: ["worker fixture warning"] });
      expect(fs.readFileSync(path.join(f.manager.runDirectory(result.id)!,"events.jsonl"),"utf8")).toContain(request.task==="tools" ? "unmet needs: github" : request.task==="effort" ? "worker features" : "default is local");
    }
  });
});
