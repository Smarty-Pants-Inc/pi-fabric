// test-reason: an actor run that does not retain its run directory must still keep the worker's stderr
// log in the archive; only a real actor run with a real process worker and relay shows the archived copy.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ActorLogStore } from "../src/actors/log-store.js";
import { ActorManager } from "../src/actors/manager.js";
import { AgentManager } from "../src/agents/manager.js";
import { WORKER_STDERR_FILE } from "../src/agents/worker-stderr.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { MeshStore } from "../src/mesh/store.js";

// Keep: the worker's captured stderr is a run trace. With retainRuns off the run directory is removed once the actor
// archive commits, so the archive must carry the log. Real process worker, real relay, real archive and cleanup.
interface Fixture { root: string; mesh: MeshStore; actors: ActorManager; agents: AgentManager }
const fixtures: Fixture[] = [];
beforeEach(() => {
  for (const key of ["PI_FABRIC_DEPTH", "PI_FABRIC_BUDGET", "PI_FABRIC_BUDGET_FILE", "PI_FABRIC_BUDGET_ID",
    "PI_FABRIC_ACTOR_SESSION_FILE", "PI_FABRIC_RUN_ROOT"]) vi.stubEnv(key, undefined);
});
afterEach(async () => {
  for (const f of fixtures.splice(0)) {
    await f.actors.close(); await f.agents.close();
    fs.rmSync(f.root, { recursive: true, force: true });
  }
  vi.restoreAllMocks(); vi.unstubAllEnvs();
});

function fixture(): Fixture {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "actor-run-archive-stderr-"));
  const meshRoot = path.join(root, "volume", "mesh");
  fs.mkdirSync(path.dirname(meshRoot), { mode: 0o700 });
  const mesh = new MeshStore(meshRoot, 64 * 1024, 100);
  const agents = new AgentManager(root, { ...DEFAULT_FABRIC_CONFIG.agents, runner: "pi", transport: "process",
    model: "test/archive", deniedModels: [], budgetUsd: 0, retainRuns: false, sessionExport: false, extensions: false,
  }, { runRoot: path.join(root, "runs"), workerPath: path.resolve("tests/fixtures/fake-worker-stderr.mjs"),
    preparePiModel: async model => model });
  const identity = { id: "session:archive-stderr", name: "Main", kind: "main" as const, sessionId: "archive-stderr" };
  const actors = new ActorManager(identity.sessionId, identity, mesh,
    { ...DEFAULT_FABRIC_CONFIG.mesh, actorPollMs: 20 }, agents, () => {},
    { actorRoot: path.join(meshRoot, "actors"), persistent: true });
  const f = { root, mesh, actors, agents };
  fixtures.push(f);
  return f;
}

describe("actor run archive keeps the worker stderr", () => {
  it("copies worker-stderr.log into the archive before cleanup removes the run directory", async () => {
    const f = fixture();
    const actor = await f.actors.create({ name: "archive-stderr", instructions: "Answer briefly.",
      runner: "pi", transport: "process", extensions: false, model: "test/archive", protected: false });
    const retain = vi.spyOn(ActorLogStore.prototype, "retainRun");
    expect(f.agents.config.retainRuns).toBe(false);
    const result = await f.actors.ask(actor.id, "Complete this run.");
    await vi.waitFor(() => expect(f.actors.inFlightCount()).toBe(0), { timeout: 10000 });
    const source = retain.mock.calls.find(([, id]) => id === result.runId)![2]!;
    await expect(retain.mock.results[0]!.value).resolves.toMatchObject({ archived: true });
    expect(fs.existsSync(source)).toBe(false); // the live run directory, and its stderr log, are gone
    expect(fs.readFileSync(path.join(actor.logDir!, result.runId!, WORKER_STDERR_FILE), "utf8"))
      .toContain("worker-stderr-fixture: startup diagnostic");
  }, 30000);
});
