import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { expect, it, vi } from "vitest";
import { AgentManager } from "../src/agents/manager.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { lockFile } from "../src/residency/file-lock.js";
import { ResidentHost } from "../src/residency/host.js";
import { residentHostId, residentRoot, type ResidentHostConfig } from "../src/residency/protocol.js";
import { canonicalResidentWakeConfig } from "../src/residency/wake-index.js";
import { requestResidentWake } from "../src/residency/wake.js";

const run = promisify(execFile);
const digest = (text: string) => createHash("sha256").update(text).digest("hex");
const json = (file: string) => JSON.parse(fs.readFileSync(file, "utf8"));
const put = (file: string, value: unknown) => fs.writeFileSync(file, JSON.stringify(value));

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
