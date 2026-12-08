import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { AgentManager } from "../src/agents/manager.js";
import { readRunStopIntent } from "../src/agents/archive-custody.js";
import type { AgentHandleInfo, AgentRunRequest, AgentRunResult } from "../src/agents/types.js";
import { ActorManager } from "../src/actors/manager.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { MeshStore, type MeshIdentity } from "../src/mesh/store.js";
import { ResidentHost } from "../src/residency/host.js";
import { RESIDENT_HOST_FORMAT, residentRoot, type ResidentHostConfig } from "../src/residency/protocol.js";
import { fleetSessionArchive } from "../src/storage/session-archive.js";

const identity: MeshIdentity = { id: "session:redrive-test", name: "main", kind: "main", sessionId: "redrive-test" };
const roots: string[] = [];
const closers: Array<() => Promise<void>> = [];

const waitFor = async (predicate: () => boolean, timeoutMs = 10_000): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("Timed out waiting for unstarted actor run");
    await new Promise(resolve => setTimeout(resolve, 10));
  }
};

const fixture = (persistent = true, closeGraceMs = 0, retainRuns = true) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "actor-unstarted-redrive-"));
  roots.push(root);
  const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
  const agents = new AgentManager(process.cwd(), { ...DEFAULT_FABRIC_CONFIG.agents, retainRuns, sessionExport: false }, {
    runRoot: path.join(root, "runs"), workerPath: path.resolve("tests/fixtures/fake-worker.mjs"),
    identityId: identity.id, mainAgentId: identity.id,
  });
  closers.push(() => agents.close());
  const actors = new ActorManager("redrive-test", identity, mesh,
    { ...DEFAULT_FABRIC_CONFIG.mesh, actorPollMs: 20, actorQueueLimit: 16 }, agents, () => {}, {
      actorRoot: path.join(root, "actors"), persistent, closeGraceMs, meshRetentionSweepPath: false,
    });
  closers.push(() => actors.close());
  return { root, mesh, agents, actors };
};

const resultFor = (request: AgentRunRequest, id: string, status: AgentRunResult["status"], inferenceStarted: boolean): AgentRunResult => ({
  id, name: request.name ?? "test-actor", task: request.task, status,
  runner: request.runner ?? "pi", transport: request.transport ?? "process", cwd: request.cwd ?? process.cwd(),
  startedAt: Date.now(), updatedAt: Date.now(), finishedAt: Date.now(),
  turns: inferenceStarted ? 1 : 0, toolCalls: 0, inferenceStarted,
  text: status === "completed" ? "review complete" : "", usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 },
});

const handleFor = (request: AgentRunRequest, id: string): AgentHandleInfo => ({
  id, name: request.name ?? "test-actor", status: "running", runner: request.runner ?? "pi",
  transport: request.transport ?? "process", cwd: request.cwd ?? process.cwd(),
  ...(request.actorId ? { actorId: request.actorId } : {}), ...(request.actorName ? { actorName: request.actorName } : {}),
});

const actorRequest = (manager: ActorManager, name = "reviewer") => manager.create({
  name, instructions: "Review each delivery.", topics: ["review.requests"], coalesce: false,
});

const publishReplay = (mesh: MeshStore, replayId = "ci-complete:abc123@2") =>
  mesh.publish({ topic: "review.requests", from: identity, kind: "ci-complete", data: { replayId }, text: "Review this change." });

const alarms = (mesh: MeshStore) => mesh.read({ topic: "ops.owner", limit: 100 })
  .filter(event => event.kind === "actor.run.unstarted");

describe("actor runs that end before inference (#15195)", () => {
  it("re-drives the same replay once, then alarms and consumes it after a second unstarted end", async () => {
    const h = fixture();
    const actor = await actorRequest(h.actors);
    const requests: AgentRunRequest[] = [];
    vi.spyOn(h.agents, "run").mockImplementation(async (request, _signal, onSpawned) => {
      requests.push(request);
      const id = randomUUID().replace(/-/g, "");
      onSpawned?.(handleFor(request, id));
      return resultFor(request, id, "stopped", false);
    });
    const replay = await publishReplay(h.mesh);
    await waitFor(() => alarms(h.mesh).length === 1 && requests.length === 2);

    expect(requests).toHaveLength(2);
    expect(requests[0]!.activationId).toBe(requests[1]!.activationId);
    expect(requests.every(request => request.task.includes(replay.id))).toBe(true);
    expect(alarms(h.mesh)).toHaveLength(1);
    expect(alarms(h.mesh)[0]).toMatchObject({
      to: identity.id,
      data: {
        actorId: actor.id,
        replayId: "ci-complete:abc123@2",
        runIds: [expect.any(String), expect.any(String)],
      },
    });
    expect(h.actors.status(actor.id)).toMatchObject({ status: "idle", queued: 0 });
    await new Promise(resolve => setTimeout(resolve, 60));
    expect(requests).toHaveLength(2);
    expect(alarms(h.mesh)).toHaveLength(1);
  });

  it("does not re-drive an ordinary mesh item without an explicit replay or delivery identity", async () => {
    const h = fixture();
    const actor = await actorRequest(h.actors, "ordinary-reviewer");
    const requests: AgentRunRequest[] = [];
    vi.spyOn(h.agents, "run").mockImplementation(async (request, _signal, onSpawned) => {
      requests.push(request);
      const id = randomUUID().replace(/-/g, "");
      onSpawned?.(handleFor(request, id));
      return resultFor(request, id, "stopped", false);
    });
    await h.mesh.publish({ topic: "review.requests", from: identity, kind: "notification", text: "ordinary delivery" });
    await waitFor(() => requests.length === 1 && h.actors.status(actor.id).status === "idle" && h.actors.status(actor.id).queued === 0);
    await new Promise(resolve => setTimeout(resolve, 60));
    expect(requests).toHaveLength(1);
    expect(alarms(h.mesh)).toHaveLength(0);
  });

  it("does not re-drive a run that started inference", async () => {
    const h = fixture(false);
    const actor = await actorRequest(h.actors);
    const requests: AgentRunRequest[] = [];
    vi.spyOn(h.agents, "run").mockImplementation(async (request, _signal, onSpawned) => {
      requests.push(request);
      const id = randomUUID().replace(/-/g, "");
      onSpawned?.(handleFor(request, id));
      return resultFor(request, id, "completed", true);
    });
    await publishReplay(h.mesh);
    await waitFor(() => requests.length === 1 && h.actors.status(actor.id).status === "idle");
    expect(requests).toHaveLength(1);
    expect(alarms(h.mesh)).toHaveLength(0);
  });

  it("recovers an unstarted session delivery once after Main reload exceeds close grace", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "actor-session-reload-unstarted-"));
    roots.push(root);
    const meshRoot = path.join(root, "mesh");
    const cursorPath = path.join(root, "actors", "mesh-cursor.json");
    const attemptsPath = path.join(root, "worker-attempts");
    const workerPath = path.join(root, "slow-stop-worker.mjs");
    fs.writeFileSync(workerPath, `
import fs from "node:fs";
const args = new Map();
for (let i = 2; i < process.argv.length; i += 2) args.set(process.argv[i].slice(2), process.argv[i + 1]);
const statusFile = args.get("status-file");
const task = fs.readFileSync(args.get("task-file"), "utf8");
const attemptsPath = ${JSON.stringify(attemptsPath)};
const attempt = fs.existsSync(attemptsPath) ? Number(fs.readFileSync(attemptsPath, "utf8")) + 1 : 1;
fs.writeFileSync(attemptsPath, String(attempt));
const now = Date.now();
const running = { id: args.get("id"), name: args.get("name"), task, status: "running", runner: args.get("runner") ?? "pi",
  transport: args.get("transport"), sessionId: String(process.pid), cwd: args.get("cwd"), startedAt: now, updatedAt: now,
  turns: 0, toolCalls: 0, text: "", exitCode: null,
  usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 } };
const writeStatus = record => {
  const temporary = statusFile + "." + process.pid + ".tmp";
  fs.writeFileSync(temporary, JSON.stringify(record));
  fs.renameSync(temporary, statusFile);
};
let stopping = false;
const stop = () => {
  if (stopping) return;
  stopping = true;
  setTimeout(() => {
    const ended = Date.now();
    writeStatus({ ...running, status: "stopped", updatedAt: ended, finishedAt: ended, error: "Agent stopped", exitCode: 0 });
    process.exit(0);
  }, 300);
};
process.on("SIGTERM", stop);
process.on("SIGINT", stop);
writeStatus(running);
if (attempt > 1) setTimeout(() => {
  const ended = Date.now();
  writeStatus({ ...running, status: "completed", inferenceStarted: true, updatedAt: ended, finishedAt: ended,
    turns: 1, text: "recovered once", exitCode: 0 });
  process.exit(0);
}, 25);
else setInterval(() => {}, 1_000);
`);
    const makeAgents = () => new AgentManager(process.cwd(), { ...DEFAULT_FABRIC_CONFIG.agents, retainRuns: true, sessionExport: false }, {
      runRoot: path.join(root, "runs"), workerPath, identityId: identity.id, mainAgentId: identity.id,
    });
    const makeActors = (mesh: MeshStore, agents: AgentManager, closeGraceMs: number) => new ActorManager(
      "session-reload", identity, mesh, { ...DEFAULT_FABRIC_CONFIG.mesh, actorPollMs: 20 }, agents, () => {}, {
        actorRoot: path.join(root, "actors"), persistent: true, closeGraceMs, meshCursorPath: cursorPath,
        meshReplayAgeMs: 60_000, meshRetentionSweepPath: false,
      },
    );
    const mesh = new MeshStore(meshRoot, 64 * 1024, 100);
    const agents = makeAgents();
    const actors = makeActors(mesh, agents, 30);
    closers.push(async () => { await actors.close(); await agents.close(); });
    const actor = await actorRequest(actors, "reload-reviewer");
    await mesh.publish({ topic: "review.requests", from: identity, kind: "ci-complete",
      data: { replayId: "session-reload:ci-complete@1" }, text: "LIVE_WITHOUT_PROGRESS reload delivery" });
    await waitFor(() => actors.status(actor.id).inFlightRun !== undefined);
    const firstRunId = actors.status(actor.id).inFlightRun!.id;
    await waitFor(() => {
      const run = agents.status(firstRunId);
      return run.status === "running" && "turns" in run && run.turns === 0;
    });
    const closeOptions: Array<{ persistentSessionReload?: boolean }> = [];
    const realClose = agents.close.bind(agents);
    vi.spyOn(agents, "close").mockImplementation((options) => {
      closeOptions.push(options ?? {});
      return realClose(options);
    });
    await actors.close();
    expect(closeOptions).toEqual([{ persistentSessionReload: true }]);
    const stopped = JSON.parse(fs.readFileSync(path.join(agents.runDirectory(firstRunId)!, "status.json"), "utf8")) as Record<string, unknown>;
    expect(stopped).toMatchObject({ status: "stopped", turns: 0 });
    expect(stopped).not.toHaveProperty("stopIntent");

    // Simulate the CI crash window: the queue is durable but the saved mesh cursor reset to the start.
    fs.writeFileSync(cursorPath, JSON.stringify({ format: 1, cursor: 0 }));
    const reloadedMesh = new MeshStore(meshRoot, 64 * 1024, 100);
    const reloadedAgents = makeAgents();
    const reloadedActors = makeActors(reloadedMesh, reloadedAgents, 5_000);
    closers.push(async () => { await reloadedActors.close(); await reloadedAgents.close(); });
    const replies = () => reloadedActors.messages(actor.id).filter(message => message.direction === "out" && !message.error);
    await waitFor(() => replies().length === 1 && reloadedActors.status(actor.id).status === "idle" && reloadedActors.status(actor.id).queued === 0, 15_000);
    expect(replies()).toHaveLength(1);
    expect(replies()[0]?.text).toBe("recovered once");
    expect(fs.readFileSync(attemptsPath, "utf8")).toBe("2");
  }, 20_000);

  it("does not re-drive an activation being removed and records removal provenance in run status", async () => {
    const h = fixture();
    const actor = await actorRequest(h.actors, "removed-reviewer");
    const runs = vi.spyOn(h.agents, "run");
    await h.mesh.publish({ topic: "review.requests", from: identity, kind: "ci-complete",
      data: { replayId: "remove:review@1" }, text: "HANG until actor removal" });
    await waitFor(() => h.actors.status(actor.id).inFlightRun !== undefined);
    const runId = h.actors.status(actor.id).inFlightRun!.id;
    // pi-fabric#1572 round 5: the mesh event in flight is live work; dropQueued archives it instead of refusing.
    const removed = await h.actors.remove(actor.id, { dropQueued: true });
    expect(removed.removed).toBe(true);
    expect(runs).toHaveBeenCalledTimes(1);
    const saved = JSON.parse(fs.readFileSync(path.join(h.agents.runDirectory(runId)!, "status.json"), "utf8"));
    expect(saved).toMatchObject({ status: "stopped", stopIntent: {
      reason: "explicit", by: { kind: identity.kind, id: identity.id }, path: "actors.remove",
    } });
    expect(alarms(h.mesh)).toHaveLength(0);
  });

  it.each([true, false])("selects removal cleanup only for non-retained runs (retainRuns=%s)", async (retainRuns) => {
    const h = fixture(true, 0, retainRuns);
    try {
      const actor = await actorRequest(h.actors, "removal-retention-reviewer");
      const runs = vi.spyOn(h.agents, "run");
      await h.mesh.publish({ topic: "review.requests", from: identity, kind: "ci-complete",
        data: { replayId: "remove-retention:review@1" }, text: "HANG until actor removal" });
      await waitFor(() => h.actors.status(actor.id).inFlightRun !== undefined);
      const runId = h.actors.status(actor.id).inFlightRun!.id;
      const runDirectory = h.agents.runDirectory(runId)!;
      expect(runDirectory).toBe(path.join(h.root, "runs", runId));
      expect(h.agents.workerIdentity(runId)).toMatchObject({ open: true });
      const session = fs.readFileSync(actor.sessionFile!, "utf8");
      const archived = fleetSessionArchive(h.mesh.root, identity.id, actor.id);
      const selections: Array<{ runId: string; workerOpen: boolean | undefined; archived: boolean; saved: unknown }> = [];
      const realCleanup = h.agents.cleanup.bind(h.agents);
      // Observe selection BEFORE real cleanup: Linux's pending native archive marker can
      // refuse consumption and otherwise mask the Windows retained-handle regression.
      // No worker identity, exit proof, stop, join, or cleanup result is synthesized.
      const cleanup = vi.spyOn(h.agents, "cleanup").mockImplementation(async (...args) => {
        selections.push({ runId: args[0], workerOpen: h.agents.workerIdentity(args[0])?.open,
          archived: fs.existsSync(path.join(archived, "session.jsonl")),
          saved: JSON.parse(fs.readFileSync(path.join(runDirectory, "status.json"), "utf8")) });
        return realCleanup(...args);
      });

      const removed = await h.actors.remove(actor.id, { dropQueued: true });
      // This is the mutation-negative assertion even when real cleanup refuses on Linux.
      expect(cleanup).toHaveBeenCalledTimes(retainRuns ? 0 : 1);
      expect(removed).toEqual({ removed: true });
      expect(h.actors.pendingRemovals()).toEqual([]);
      expect(h.actors.cleanupObligation(actor.id)).toBeUndefined();
      expect(() => h.actors.status(actor.id)).toThrow(/Unknown Fabric actor/);
      expect(fs.existsSync(path.join(h.root, "actors", `removal-${actor.id}.json`))).toBe(false);
      expect(fs.existsSync(path.dirname(actor.sessionFile!))).toBe(false);
      expect(fs.readFileSync(path.join(archived, "session.jsonl"), "utf8")).toBe(session);
      expect(runs).toHaveBeenCalledTimes(1);
      expect(alarms(h.mesh)).toHaveLength(0);
      const saved = retainRuns
        ? JSON.parse(fs.readFileSync(path.join(runDirectory, "status.json"), "utf8"))
        : selections[0]?.saved;
      expect(saved).toMatchObject({ status: "stopped", stopIntent: {
        reason: "explicit", by: { kind: identity.kind, id: identity.id }, path: "actors.remove",
      } });
      if (retainRuns) {
        expect(h.agents.runDirectory(runId)).toBe(runDirectory);
        expect(h.agents.status(runId)).toMatchObject({ status: "stopped" });
        expect(h.agents.workerIdentity(runId)).toMatchObject({ open: false });
      } else {
        expect(selections).toEqual([expect.objectContaining({ runId, workerOpen: false, archived: true })]);
      }
    } finally {
      await h.actors.close();
      await h.agents.close();
      fs.rmSync(h.root, { recursive: true, force: true });
    }
  }, 20_000);

  it("records explicit actors.stop provenance in terminal run status without re-driving", async () => {
    const h = fixture();
    const actor = await actorRequest(h.actors, "stopped-reviewer");
    await h.mesh.publish({ topic: "review.requests", from: identity, kind: "ci-complete",
      data: { replayId: "stop:review@1" }, text: "HANG until explicitly stopped" });
    await waitFor(() => h.actors.status(actor.id).inFlightRun !== undefined);
    const runId = h.actors.status(actor.id).inFlightRun!.id;
    const stopped = await h.actors.stop(actor.id, undefined, true);
    expect(stopped.status).toBe("stopped");
    const saved = JSON.parse(fs.readFileSync(path.join(h.agents.runDirectory(runId)!, "status.json"), "utf8"));
    expect(saved).toMatchObject({ status: "stopped", stopIntent: {
      reason: "explicit", by: { kind: identity.kind, id: identity.id }, path: "actors.stop",
    } });
    expect(alarms(h.mesh)).toHaveLength(0);
  });
});

describe("stop-intent provenance remains additive", () => {
  const managerFixture = () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "agent-stop-intent-"));
    roots.push(root);
    const manager = new AgentManager(root, { ...DEFAULT_FABRIC_CONFIG.agents, retainRuns: true, sessionExport: false }, {
      runRoot: path.join(root, "runs"), workerPath: path.resolve("tests/fixtures/fake-worker.mjs"),
      identityId: identity.id, mainAgentId: identity.id,
    });
    closers.push(() => manager.close());
    return { root, manager };
  };

  it("records the direct agents.stop caller in terminal run status", async () => {
    const h = managerFixture();
    const handle = await h.manager.spawn({
      name: "direct-stop", task: "HANG", actorId: "a".repeat(32), actorName: "direct-stop", residency: "session",
      runner: "pi", transport: "process", extensions: false,
    });
    await waitFor(() => h.manager.status(handle.id)?.status === "running");
    const result = await h.manager.stop(handle.id);
    expect(result).toMatchObject({ status: "stopped", stopIntent: {
      reason: "explicit", by: { kind: "main", id: identity.id }, path: "agents.stop",
    } });
    const saved = JSON.parse(fs.readFileSync(path.join(h.manager.runDirectory(handle.id)!, "status.json"), "utf8"));
    expect(saved.stopIntent).toMatchObject({ by: { kind: "main", id: identity.id }, path: "agents.stop" });
  }, 15_000);

  it.each([
    ["session", "session-reset"],
    ["durable", "residency-teardown"],
  ] as const)("records %s teardown provenance in terminal run status", async (residency, expectedPath) => {
    const h = managerFixture();
    const handle = await h.manager.spawn({
      name: `${residency}-teardown`, task: "HANG", actorId: "b".repeat(32), actorName: `${residency}-teardown`, residency,
      runner: "pi", transport: "process", extensions: false,
    });
    await waitFor(() => h.manager.status(handle.id)?.status === "running");
    await h.manager.close();
    const saved = JSON.parse(fs.readFileSync(path.join(h.manager.runDirectory(handle.id)!, "status.json"), "utf8"));
    expect(saved).toMatchObject({ status: "stopped", stopIntent: {
      reason: "teardown", by: { kind: "main", id: identity.id }, path: expectedPath,
    } });
  }, 15_000);

  it("still parses legacy status with no stopIntent and old stopIntent fields", () => {
    const h = managerFixture();
    expect(readRunStopIntent(h.root, { id: "legacy", status: "stopped" })).toBeUndefined();
    expect(readRunStopIntent(h.root, { id: "legacy", stopIntent: { reason: "explicit", requestedAt: 42 } }))
      .toEqual({ reason: "explicit", requestedAt: 42 });
  });
});

const residentWorker = (progressed: boolean) => `#!/usr/bin/env node
import fs from "node:fs";
const args = new Map();
for (let i = 2; i < process.argv.length; i += 2) args.set(process.argv[i].slice(2), process.argv[i + 1]);
const statusFile = args.get("status-file");
const taskFile = args.get("task-file");
const task = fs.readFileSync(taskFile, "utf8");
const now = Date.now();
const base = { id: args.get("id"), name: args.get("name"), task, runner: "pi", transport: "process",
  cwd: args.get("cwd"), startedAt: now, updatedAt: now, turns: 0, toolCalls: 0,
  text: "", usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 } };
const write = record => {
  const temporary = statusFile + "." + process.pid + ".tmp";
  fs.writeFileSync(temporary, JSON.stringify(record));
  fs.renameSync(temporary, statusFile);
};
if (args.get("resident-startup-probe") === "true") {
  write({ ...base, status: "completed", text: "resident worker startup verified", finishedAt: Date.now() });
  process.exit(0);
}
const stateFile = new URL("./provider-state/attempts", import.meta.url);
const tasksFile = new URL("./tasks.jsonl", import.meta.url);
fs.appendFileSync(tasksFile, JSON.stringify({ runId: args.get("id"), task }) + "\\n");
const attempt = fs.existsSync(stateFile) ? Number(fs.readFileSync(stateFile, "utf8")) + 1 : 1;
fs.writeFileSync(stateFile, String(attempt));
if (attempt === 1) {
  const progress = ${JSON.stringify(progressed ? { inferenceStarted: true, turns: 1, toolCalls: 1 } : { inferenceStarted: false })};
  const stop = () => { write({ ...base, status: "stopped", ...progress, error: "Agent stopped", finishedAt: Date.now(), exitCode: 0 }); process.exit(0); };
  process.on("SIGTERM", stop);
  process.on("SIGINT", stop);
  write({ ...base, status: "running", ...progress, exitCode: null });
  setInterval(() => {}, 1000);
} else {
  write({ ...base, status: "completed", inferenceStarted: true, turns: 1, text: "Resident replay reviewed.", finishedAt: Date.now(), exitCode: 0 });
  process.exit(0);
}
`;

describe("actor close teardown witness (#4605)", () => {
  it("S1 records session-reset when a non-persistent session closes before inference", async () => {
    const h = fixture(false);
    onTestFinished(async () => {
      await h.actors.close();
      await h.agents.close();
      h.mesh.closeState();
      fs.rmSync(h.root, { recursive: true, force: true });
    });
    const actor = await actorRequest(h.actors);
    await h.mesh.publish({ topic: "review.requests", from: identity, kind: "notification", text: "HANG until session close" });
    await waitFor(() => h.actors.status(actor.id).inFlightRun !== undefined);
    const runId = h.actors.status(actor.id).inFlightRun!.id;
    await waitFor(() => {
      const run = h.agents.status(runId);
      return run.status === "running" && "turns" in run && run.turns === 0 && run.toolCalls === 0;
    });
    const statusFile = path.join(h.agents.runDirectory(runId)!, "status.json");
    await h.actors.close();
    const stopped = JSON.parse(fs.readFileSync(statusFile, "utf8"));
    expect(stopped).toMatchObject({ status: "stopped", stopIntent: {
      reason: "teardown", by: { kind: identity.kind, id: identity.id }, path: "session-reset",
    } });
  }, 40_000);

  it.each([
    { shape: "V1 unbatched stable replay ID", replay: true },
    { shape: "V2 unbatched ordinary event", replay: false },
    { shape: "V3 batched stable replay ID", replay: true, batchWindowMs: 30 },
    { shape: "V4 batched ordinary event", replay: false, batchWindowMs: 30 },
    { shape: "V5 unbatched ordinary event", replay: false, progressed: true },
  ])("$shape re-drives the same event after resident teardown", async ({ replay, batchWindowMs, progressed = false }) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "resident-unstarted-redrive-"));
    const hosts: ResidentHost[] = [];
    let router: MeshStore | undefined;
    onTestFinished(async () => {
      for (const host of hosts.reverse()) await host.close();
      router?.closeState();
      fs.rmSync(root, { recursive: true, force: true });
    });
    const stateRoot = path.join(root, "provider-state");
    fs.mkdirSync(stateRoot, { recursive: true, mode: 0o700 });
    const workerPath = path.join(root, "fake-worker.mjs");
    const taskLog = path.join(root, "tasks.jsonl");
    fs.writeFileSync(workerPath, residentWorker(progressed), { mode: 0o700 });
    const meshRoot = path.join(root, "mesh");
    const config: ResidentHostConfig = {
      format: RESIDENT_HOST_FORMAT, rootId: "session:resident-redrive", sessionId: "resident-redrive",
      cwd: root, projectRoot: root, meshRoot, actorRoot: path.join(root, "actors"),
      residencyRoot: residentRoot(meshRoot, "session:resident-redrive"), fullCodeMode: true,
      agents: { ...DEFAULT_FABRIC_CONFIG.agents, retainRuns: true, sessionExport: false, timeoutMs: 120_000 },
      mesh: { ...DEFAULT_FABRIC_CONFIG.mesh, actorPollMs: 20 }, retention: DEFAULT_FABRIC_CONFIG.retention,
      workerPath, fabricExtensionPath: path.resolve("dist/index.js"), piBinary: process.execPath,
      claudeBinary: "claude", vedaBinary: "veda",
      piModels: { available: [{ provider: "fake", id: "fake-model" }], aliases: {}, defaultModel: "fake/fake-model" },
    };
    fs.mkdirSync(config.residencyRoot, { recursive: true });
    fs.writeFileSync(path.join(config.residencyRoot, "config.json"), JSON.stringify(config));
    router = new MeshStore(meshRoot, 64 * 1024, 100);
    const start = async () => {
      const host = new ResidentHost(config);
      hosts.push(host);
      await host.start();
      return host;
    };
    const host = await start();
    const actor = await host.actors.create({ name: "resident-reviewer", instructions: "Review each request.",
      runner: "pi", model: "fake/fake-model", transport: "process", extensions: false, tools: [],
      topics: ["review.requests"], coalesce: false, residency: "durable",
      ...(batchWindowMs === undefined ? {} : { batchWindowMs }) });
    const replayId = replay ? "resident-ci-complete:abc@3" : undefined;
    const event = await router.publish({ topic: "review.requests", from: identity,
      ...(replayId ? { kind: "ci-complete", data: { replayId }, text: "Review this replay." }
        : { kind: "notification", text: "ordinary delivery" }) });
    await waitFor(() => Boolean(host.actors.status(actor.id).inFlightRun));
    await waitFor(() => fs.existsSync(taskLog));
    const firstRunId = host.actors.status(actor.id).inFlightRun!.id;
    const firstStatusFile = path.join(config.residencyRoot, "runs", firstRunId, "status.json");
    await waitFor(() => fs.existsSync(firstStatusFile));
    if (progressed) await waitFor(() => {
      const run = host.agents.status(firstRunId);
      return run.status === "running" && "turns" in run && run.inferenceStarted === true && run.turns > 0 && run.toolCalls > 0;
    });
    const firstStatus = JSON.parse(fs.readFileSync(firstStatusFile, "utf8"));
    if (progressed) {
      expect(firstStatus).toMatchObject({ status: "running", inferenceStarted: true, turns: 1, toolCalls: 1 });
    } else {
      expect(firstStatus).toMatchObject({ status: "running", inferenceStarted: false, turns: 0, toolCalls: 0 });
    }

    await host.close();
    const stopped = JSON.parse(fs.readFileSync(firstStatusFile, "utf8")) as Record<string, unknown>;
    if (progressed) {
      expect(stopped).toMatchObject({ status: "stopped", stopIntent: {
        reason: "teardown", requestedAt: expect.any(Number), by: { kind: expect.any(String), id: expect.any(String) },
      } });
      expect(fs.existsSync(path.join(path.dirname(firstStatusFile), "settlement.json"))).toBe(false);
    } else {
      expect(stopped).toMatchObject({ status: "stopped", stopIntent: {
        reason: "teardown", requestedAt: expect.any(Number), by: { kind: expect.any(String), id: expect.any(String) }, path: "residency-teardown",
      } });
    }

    const restarted = await start();
    await waitFor(() => {
      const status = restarted.actors.status(actor.id);
      return status.status === "idle" && status.queued === 0 && status.inFlightRun === undefined &&
        status.lastRunId !== undefined && status.lastRunId !== firstRunId;
    });
    const prompts = fs.readFileSync(taskLog, "utf8").trim().split("\n")
      .map(line => JSON.parse(line) as { runId: string; task: string });
    expect(prompts.map(prompt => prompt.runId)).toEqual([firstRunId, restarted.actors.status(actor.id).lastRunId]);
    for (const { task } of prompts) {
      expect(task).toContain(event.id);
      if (replayId) expect(task).toContain(replayId);
    }
    expect(alarms(router)).toHaveLength(0);
  }, 60_000);
});
