import { execFile, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { expect, it, vi } from "vitest";
import { AgentManager } from "../src/agents/manager.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { FileLockBusy, lockFile } from "../src/residency/file-lock.js";
import { ResidentHost } from "../src/residency/host.js";
import { ResidentActorClient } from "../src/residency/actor-client.js";
import { residentHostId, residentRoot, type ResidentHostConfig } from "../src/residency/protocol.js";
import { ROOT_PARTICIPANT_FRESH_MS } from "../src/residency/operator-safety.js";
import { processStartTime, residentProcessAlive } from "../src/residency/process-identity.js";
import { canonicalResidentWakeConfig } from "../src/residency/wake-index.js";
import { requestResidentWake } from "../src/residency/wake.js";
import { writeParticipantFile } from "../src/topology/participant-files.js";
import { rootParticipantKey } from "./helpers/dead-root-fixture.js";

const run = promisify(execFile);
const digest = (text: string) => createHash("sha256").update(text).digest("hex");
const json = (file: string) => JSON.parse(fs.readFileSync(file, "utf8"));
const put = (file: string, value: unknown) => fs.writeFileSync(file, JSON.stringify(value));
const snapshotTree = (directory: string): Array<{ name: string; kind: "dir" | "file"; bytes?: string; ino: number }> =>
  fs.readdirSync(directory, { recursive: true, withFileTypes: true })
    .map(entry => {
      const file = path.join(entry.parentPath, entry.name);
      const stat = fs.lstatSync(file);
      return { name: path.relative(directory, file), kind: entry.isDirectory() ? "dir" as const : "file" as const,
        ...(entry.isFile() ? { bytes: fs.readFileSync(file).toString("base64") } : {}), ino: stat.ino };
    })
    .sort((left, right) => left.name.localeCompare(right.name));

it.skipIf(process.platform !== "linux")("archives both durable scopes through the built CLI without activating a config-mismatched resident", async () => {
  const directory = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "fabric-offline-stop-")));
  const meshRoot = path.join(directory, "mesh"), rootId = "session:offline-stop-scratch", sessionId = "offline-stop-scratch";
  const residencyRoot = residentRoot(meshRoot, rootId), actorRoot = path.join(meshRoot, "actors"), sessionActorRoot = path.join(actorRoot, sessionId);
  const piBinary = path.join(directory, "synthetic-pi"), modelLaunches = path.join(directory, "model-launches");
  fs.writeFileSync(piBinary, `#!/bin/sh\nprintf 'launch\\n' >> '${modelLaunches}'\nexit 97\n`, { mode: 0o700 });
  const config: ResidentHostConfig = { format: 1, rootId, sessionId, cwd: directory, projectRoot: directory, meshRoot, actorRoot, sessionActorRoot, residencyRoot,
    fullCodeMode: true, agents: { ...DEFAULT_FABRIC_CONFIG.agents }, retention: { ...DEFAULT_FABRIC_CONFIG.retention },
    mesh: { ...DEFAULT_FABRIC_CONFIG.mesh, actorQueueLimit: 1 }, workerPath: path.resolve("tests/fixtures/fake-worker.mjs"),
    fabricExtensionPath: path.resolve("dist/index.js"), piBinary, claudeBinary: path.join(directory, "absent-claude"), vedaBinary: path.join(directory, "absent-veda"),
    piModels: { available: [{ provider: "synthetic", id: "model" }], aliases: {}, defaultModel: "synthetic/model" } };
  // Count calls at the test provider boundary and prove the counter can actually fire.
  const model = vi.spyOn(AgentManager.prototype, "run").mockImplementation(async (_request, _signal, onSpawned) => {
    const id = randomUUID().replaceAll("-", "");
    onSpawned?.({ id } as never);
    return { id, status: "completed", text: "synthetic reply", toolCalls: 0, startedAt: Date.now(), finishedAt: Date.now() } as never;
  });
  const configFile = path.join(residencyRoot, "config.json"), routesFile = path.join(residencyRoot, "wake-routes.json");
  const pendingFile = path.join(residencyRoot, "offline-stop-pending.json");
  const host = new ResidentHost(config);
  const args = ["--resident", residencyRoot, "--mesh-root", meshRoot, "--confirm-dead-root", rootId, "--drop-queued"];
  const cli = (action: string, flags: string[] = []) => run(process.execPath, [path.resolve("bin/fabric-actors"), action, ...args, ...flags],
    { env: { HOME: directory, PATH: process.env.PATH }, cwd: directory, timeout: 20_000 });
  const offline = () => cli("stop-offline", ["--main-stopped", "--evidence", "Disposable owner exited; no Main was started"]);
  try {
    fs.mkdirSync(residencyRoot, { recursive: true });
    put(configFile, config);
    await host.start();
    const create = (name: string, scope: "project" | "session") => host.actors.create({ name, scope,
      instructions: "reply", model: "synthetic/model", transport: "process", residency: "durable", extensions: false });
    const control = await create("model-counter-control", "project");
    expect(await host.actors.ask(control.id, "model counter control")).toBeDefined();
    expect(model).toHaveBeenCalledTimes(1);
    await host.actors.stop(control.id, undefined, true);
    model.mockClear();
    const project = await create("held-project", "project"), session = await create("held-session", "session");
    const actors = [project, session];
    const scopeRoots = [actorRoot, sessionActorRoot];
    await expect(offline()).rejects.toMatchObject({ code: 1, stderr: expect.stringMatching(/Live process|host\.lock is held/) });
    host.actors.pauseForRelease({ strict: true });
    const items = actors.map(actor => host.actors.withReleaseAdmission(() => ["first", "second", "third"].map(text => host.actors.tell(actor.id, text).messageId)));
    await host.actors.checkpointForRelease();
    const snapshots = actors.map((actor, i) => {
      const actorDir = path.join(scopeRoots[i]!, actor.id);
      const file = path.join(actorDir, fs.readdirSync(actorDir).find(name => /^queue-.*\.json$/.test(name))!);
      const saved = json(file);
      expect(saved.items.map((item: { id: string }) => [item.id, saved.placements[item.id] ?? "queued"]))
        .toEqual(items[i]!.map((id, j) => [id, j ? "overflow" : "queued"]));
      return { file, saved, actorDir };
    });
    await host.close();
    expect(fs.existsSync(path.join(residencyRoot, "owner.json"))).toBe(false);
    for (const { file, saved } of snapshots) expect(json(file).items).toEqual(saved.items);
    const routes = { format: 1, rootId, hostId: residentHostId(rootId), configJson: canonicalResidentWakeConfig(config),
      actors: actors.map(actor => ({ id: actor.id, name: actor.name, topics: ["fixture.stop"] })) };
    put(routesFile, routes);
    const launch = vi.fn(async () => {});
    const wake = () => requestResidentWake(residencyRoot, { id: "synthetic" }, launch, undefined,
      { allowed: () => true, exclusive: async callback => callback() });
    await wake();
    expect(launch).toHaveBeenCalledTimes(1);
    fs.unlinkSync(path.join(residencyRoot, "wake-request.json"));
    launch.mockClear();
    put(configFile, { ...config, mainStartedAt: 1 }); // one-field drift, on the same files
    await expect(wake()).rejects.toMatchObject({ code: "RESIDENT_WAKE_CONFIG_MISMATCH" });
    expect(launch).not.toHaveBeenCalled();
    expect(fs.existsSync(path.join(residencyRoot, "wake-request.json"))).toBe(false);
    // A real host created and released the kernel fence. Vitest still owns the
    // process, so model the exited host by changing diagnostics, not the inode.
    const hostLock = path.join(residencyRoot, "host.lock");
    const markDead = () => put(hostLock, { ...json(hostLock), pid: 2147483647, processStartTime: "1" });
    markDead();
    put(path.join(residencyRoot, "owner.json"), { format: 1, hostId: routes.hostId, pid: 2147483647, processStartTime: "1" });
    await expect(cli("stop", ["--actor", project.id])).rejects.toMatchObject({ code: 1, stderr: expect.stringContaining("Root resident host is not live") });
    const lock = await lockFile(path.join(residencyRoot, "wake.lock"), 0, true);
    try { await expect(offline()).rejects.toMatchObject({ code: 1, stderr: expect.stringContaining("waiting for lock") }); }
    finally { fs.closeSync(lock); }
    const late = snapshots.at(-1)!;
    fs.writeFileSync(late.file, "not JSON");
    await expect(offline()).rejects.toMatchObject({ code: 1, stderr: expect.stringContaining("Unreadable offline stop record") });
    expect(fs.existsSync(pendingFile)).toBe(false);
    expect(json(routesFile)).toEqual(routes);
    expect(json(snapshots[0]!.file)).toEqual(snapshots[0]!.saved);
    expect(snapshots.every(({ actorDir }) => !fs.existsSync(path.join(actorDir, "stopped-queues")))).toBe(true);
    put(late.file, late.saved);
    // A partial transaction must also stop a non-wake/direct startup at the
    // host fence even when it doesn't consult wake-routes. Retained work stays put.
    put(pendingFile, { format: 1, rootId });
    const contender = new ResidentHost(config);
    try { await expect(contender.start()).rejects.toThrow(/Offline actor stop is incomplete/); }
    finally { await contender.close(); }
    expect(model).not.toHaveBeenCalled();
    expect(json(late.file)).toEqual(late.saved);
    fs.unlinkSync(pendingFile);
    markDead();
    const { stdout } = await offline();
    const receipt = JSON.parse(stdout);
    expect(receipt).toMatchObject({ live: 0, archived: 6, actorIds: expect.arrayContaining(actors.map(actor => actor.id)) });
    expect(json(receipt.receiptFile)).toMatchObject({ live: 0, archived: 6 });
    expect(fs.existsSync(pendingFile)).toBe(false);
    expect(json(routesFile)).toEqual({ ...routes, actors: [] });
    expect(json(configFile).mainStartedAt).toBe(1);
    for (const [i, { file, saved }] of snapshots.entries()) {
      const { placements, ...checkpoint } = saved;
      expect(json(file)).toEqual({ ...checkpoint, items: [] });
      const actorId = actors[i]!.id;
      const row = json(path.join(scopeRoots[i]!, "actors.json")).actors.find((row: { id: string }) => row.id === actorId);
      expect(row).toMatchObject({ status: "stopped", stopReason: "explicit" });
      const record = receipt.archives.find((record: { actorId: string }) => record.actorId === actorId);
      const archive = fs.readFileSync(record.archive, "utf8");
      expect(digest(archive)).toBe(record.sha256);
      const [header, ...lines] = archive.trimEnd().split("\n").map(line => JSON.parse(line));
      expect(header).toMatchObject({ format: 1, kind: "header", actorId, counts: { queued: 1, overflow: 2 } });
      expect(lines).toEqual(saved.items.map((item: { id: string }) => ({ kind: placements[item.id] ?? "queued", item })));
      expect(fs.readFileSync(path.join(path.dirname(record.archive), "moved-to.jsonl"), "utf8").trim()).toBe(JSON.stringify(record));
    }
    expect(model).not.toHaveBeenCalled();
    // A later explicit start (after the stop, never as part of it) cannot run these queues either.
    const restarted = new ResidentHost(config);
    try {
      await restarted.start();
      expect(actors.map(actor => restarted.actors.status(actor.id).status)).toEqual(["stopped", "stopped"]);
      expect(model).not.toHaveBeenCalled();
    } finally { await restarted.close(); }
    expect(fs.existsSync(modelLaunches)).toBe(false);
    console.log("OFFLINE_STOP_EVIDENCE", JSON.stringify({ nativeModelLaunches: 0, mismatch: "RESIDENT_WAKE_CONFIG_MISMATCH", matchesLaunchCallbacks: 1,
      refusedWakeLaunchCallbacks: launch.mock.calls.length, liveStopRefused: true, unreadableRefusedBeforeEffects: true,
      wakeFenceRefused: true, live: receipt.live, archived: receipt.archived, exactArchivePayloadReadback: true,
      overflow: receipt.archives.reduce((sum: number, record: { counts: { overflow: number } }) => sum + record.counts.overflow, 0),
      positiveControlModelCalls: 1, modelCalls: model.mock.calls.length }));
  } finally {
    await host.close();
    model.mockRestore();
    fs.rmSync(directory, { recursive: true, force: true });
  }
}, 45_000);

type ChildExit = { code: number | null; signal: NodeJS.Signals | null };

it.skipIf(process.platform !== "linux")("retire-residency stops a real live resident process whose root Main is dead and restart config differs", async () => {
  const deadPid = 2147483647;
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "fabric-live-dead-main-")));
  const meshRoot = path.join(root, "mesh");
  const sessionId = "00000000-0000-4000-8000-0000000a11ce";
  const rootId = `session:${sessionId}`;
  const residencyRoot = residentRoot(meshRoot, rootId);
  // Actor files live inside the residency tree so retirement moves them with it.
  const actorRoot = path.join(residencyRoot, "actors");
  const sessionActorRoot = path.join(actorRoot, sessionId);
  const configFile = path.join(residencyRoot, "config.json");
  const ownerFile = path.join(residencyRoot, "owner.json");
  const piFixture = path.resolve("tests/fixtures/resident-host-wire-pi.mjs");
  const config: ResidentHostConfig = {
    format: 1, rootId, sessionId, cwd: root, projectRoot: root, meshRoot, actorRoot, sessionActorRoot, residencyRoot,
    fullCodeMode: true, agents: { ...DEFAULT_FABRIC_CONFIG.agents, budgetUsd: 0 }, retention: { ...DEFAULT_FABRIC_CONFIG.retention },
    mesh: { ...DEFAULT_FABRIC_CONFIG.mesh, actorPollMs: 30, residentIdleExitMs: 2_000 },
    workerPath: path.resolve("tests/fixtures/fake-worker.mjs"), fabricExtensionPath: path.resolve("dist/index.js"),
    piBinary: piFixture, claudeBinary: path.join(root, "absent-claude"), vedaBinary: path.join(root, "absent-veda"),
    piModels: { available: [{ provider: "synthetic", id: "model" }], aliases: {}, defaultModel: "synthetic/model" },
  };
  fs.mkdirSync(residencyRoot, { recursive: true, mode: 0o700 });
  put(configFile, config);
  let stderr = "";
  // A real separate resident process: the wire fixture runs the compiled runResidentHost path.
  const child = spawn(process.execPath, [piFixture], {
    cwd: root,
    env: { ...process.env, HOME: root, PATH: process.env.PATH, PI_FABRIC_RESIDENT_CONFIG: configFile },
    stdio: ["pipe", "pipe", "pipe"],
  });
  let childExit: ChildExit | undefined;
  const exited = new Promise<ChildExit>((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", (code, signal) => { childExit = { code, signal }; resolve(childExit); });
  });
  const waitExit = (ms: number): Promise<ChildExit | undefined> => new Promise(resolve => {
    let settled = false;
    const timer = setTimeout(() => { if (!settled) { settled = true; resolve(undefined); } }, ms);
    void exited.then(value => { if (!settled) { settled = true; clearTimeout(timer); resolve(value); } },
      () => { if (!settled) { settled = true; clearTimeout(timer); resolve(undefined); } });
  });
  child.stderr?.on("data", chunk => { stderr += chunk; });
  try {
    await vi.waitFor(() => {
      expect(fs.existsSync(ownerFile)).toBe(true);
      const ready = json(path.join(residencyRoot, "maintenance-ready.json")) as { token?: string };
      expect(ready.token).toBe((json(ownerFile) as { token?: string }).token);
    }, { timeout: 20_000, interval: 20 });
    const owner = json(ownerFile) as { pid: number; processStartTime: string; token: string; hostId: string };
    expect(owner.pid).toBe(child.pid);
    expect(owner.processStartTime).toMatch(/^\d+$/);
    expect(residentProcessAlive(owner.pid, owner.processStartTime)).toBe(true);
    // Dead root Main: stale participant with an absent PID and no live root lease.
    writeParticipantFile(meshRoot, { key: rootParticipantKey(rootId),
      value: { id: rootId, rootId, kind: "root", ownerHostId: rootId, ownerIdentityId: rootId,
        mainProcess: { pid: deadPid, host: os.hostname(), startTime: "1" } },
      version: 1, updatedAt: Date.now() - 3 * ROOT_PARTICIPANT_FRESH_MS, updatedBy: { id: rootId, name: "main", kind: "main" } });
    // The restart config differs from the running host config, so dormancy is disabled.
    put(configFile, { ...config, futureAuthority: { grants: ["all"] } });
    const actorClient = new ResidentActorClient(meshRoot, rootId, 10_000);
    const actor = await actorClient.createActor({ name: "retained", instructions: "wait", residency: "durable" });
    await vi.waitFor(async () => {
      const status = await actorClient.actorStatus(actor.id);
      const all = await actorClient.actors();
      expect(all.filter(row => row.rootId === rootId).map(row => ({ id: row.id, residency: row.residency, status: row.status })))
        .toEqual([{ id: actor.id, residency: "durable", status: "idle" }]);
      expect(status.status).toBe("idle");
    }, { timeout: 10_000, interval: 20 });
    await vi.waitFor(() => expect(stderr).toContain("resident dormancy disabled"), { timeout: 10_000, interval: 20 });
    const actorDirectory = path.join(actorRoot, actor.id);
    expect(fs.existsSync(actorDirectory)).toBe(true);
    const actorTreeBefore = snapshotTree(actorRoot);
    expect(actorTreeBefore.some(entry => entry.name === actor.id && entry.kind === "dir")).toBe(true);
    expect(actorTreeBefore.some(entry => entry.name === "actors.json" && entry.kind === "file")).toBe(true);
    expect(fs.existsSync(path.join(residencyRoot, "wake-request.json"))).toBe(false);

    const observe = async () => {
      const current = fs.existsSync(ownerFile) ? json(ownerFile) as { pid: number; processStartTime: string } : undefined;
      const residentAlive = current ? residentProcessAlive(current.pid, current.processStartTime)
        : residentProcessAlive(owner.pid, owner.processStartTime);
      let hostLockHeld = false;
      try { fs.closeSync(await lockFile(path.join(residencyRoot, "host.lock"), 0, true)); }
      catch (error) { hostLockHeld = error instanceof FileLockBusy; }
      return { residentAlive, hostLockHeld };
    };
    expect(await observe()).toEqual({ residentAlive: true, hostLockHeld: true });
    const evidenceLine = "offline operator check: no Main process serves this root";
    const retire = await (async () => {
      try {
        const { stdout, stderr: err } = await run(process.execPath, [path.resolve("bin/fabric-actors"), "retire-residency",
          "--resident", residencyRoot, "--mesh-root", meshRoot, "--confirm-dead-root", rootId, "--main-stopped", "--evidence", evidenceLine],
          { env: { HOME: root, PATH: process.env.PATH }, cwd: root, timeout: 20_000 });
        return { code: 0, out: stdout, err };
      } catch (error) {
        const failure = error as { code?: number; stdout?: string; stderr?: string };
        return { code: failure.code ?? 1, out: failure.stdout ?? "", err: failure.stderr ?? "" };
      }
    })();
    const retireText = (retire.err || retire.out).trim();
    console.log("LIVE_DEAD_MAIN_EVIDENCE", JSON.stringify({ owner: { pid: owner.pid, processStartTime: owner.processStartTime },
      retire: { code: retire.code, text: retireText.slice(0, 500), residencyExists: fs.existsSync(residencyRoot), after: await observe() } }));
    expect(retire.code, retireText).toBe(0);
    const receipt = JSON.parse(retire.out) as { resident: string; action: string; dryRun: boolean; retired: boolean; archive: string; auditFile: string };
    expect(receipt).toMatchObject({ resident: residencyRoot, action: "retire-residency", dryRun: false, retired: true });
    expect(fs.existsSync(residencyRoot)).toBe(false);
    expect(fs.existsSync(receipt.archive)).toBe(true);
    expect(fs.existsSync(receipt.auditFile)).toBe(true);
    expect(JSON.parse(fs.readFileSync(receipt.auditFile, "utf8"))).toMatchObject({ mainStopped: true, rootId,
      operatorAttestation: evidenceLine, plan: { rename: { from: residencyRoot, to: receipt.archive }, delete: [] } });
    const exit = await waitExit(10_000);
    expect(exit, `resident process did not exit; exit=${JSON.stringify(childExit)} stderr=${stderr}`).toBeDefined();
    expect(exit).toMatchObject({ code: 0, signal: null });
    expect(residentProcessAlive(owner.pid, owner.processStartTime)).toBe(false);
    expect(processStartTime(owner.pid)).not.toBe(owner.processStartTime);
    const archivedLock = path.join(receipt.archive, "host.lock");
    expect(fs.existsSync(archivedLock)).toBe(true);
    const archivedLockFd = await lockFile(archivedLock, 0, true);
    fs.closeSync(archivedLockFd);
    const archivedActorRoot = path.join(receipt.archive, path.relative(residencyRoot, actorRoot));
    const actorTreeAfter = snapshotTree(archivedActorRoot);
    // Closing the host rewrites its registry/admission records in place (atomic replace); no path is
    // dropped, and every moved directory keeps its original inode as the whole tree changes path.
    expect(actorTreeAfter.map(entry => `${entry.kind}:${entry.name}`))
      .toEqual(actorTreeBefore.map(entry => `${entry.kind}:${entry.name}`));
    for (const entry of actorTreeBefore.filter(item => item.kind === "dir")) {
      expect(actorTreeAfter.find(item => item.name === entry.name)?.ino, entry.name).toBe(entry.ino);
    }
    const hostRewrittenOnClose = new Set(["actors.json", path.join(sessionId, "admission.json")]);
    for (const entry of actorTreeBefore.filter(item => item.kind === "file" && !hostRewrittenOnClose.has(item.name))) {
      expect(actorTreeAfter.find(item => item.name === entry.name), entry.name).toEqual(entry);
    }
    expect(fs.existsSync(path.join(receipt.archive, "wake-request.json"))).toBe(false);
    expect(fs.existsSync(actorRoot)).toBe(false);
    expect(fs.existsSync(path.join(receipt.archive, "owner.json"))).toBe(false);
    const archivedRegistry = json(path.join(archivedActorRoot, "actors.json")) as {
      actors: Array<{ id: string; rootId: string; name: string; residency: string; status: string }>;
    };
    expect(archivedRegistry.actors.filter(row => row.rootId === rootId))
      .toMatchObject([{ id: actor.id, name: "retained", residency: "durable", status: "idle" }]);
    console.log("RESIDENT_RETIRE_PROOF", JSON.stringify({ residentPid: owner.pid,
      ownerGone: !residentProcessAlive(owner.pid, owner.processStartTime), exit, hostLockFree: true,
      archive: receipt.archive, auditFile: receipt.auditFile, actorEntriesMoved: actorTreeAfter.length }));
  } finally {
    child.stdin?.end();
    if (child.exitCode === null && child.signalCode === null) {
      try { child.kill("SIGTERM"); } catch { /* exited */ }
      if (!await waitExit(10_000)) {
        try { child.kill("SIGKILL"); } catch { /* exited */ }
        await waitExit(5_000);
      }
    }
    fs.rmSync(root, { recursive: true, force: true });
  }
}, 60_000);
