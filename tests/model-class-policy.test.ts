import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ActorManager } from "../src/actors/manager.js";
import { AgentManager } from "../src/agents/manager.js";
import { FabricModelClassDeniedError, loadModelClassTable } from "../src/agents/model-class-policy.js";
import { ProcessTransport } from "../src/agents/transports/process-transport.js";
import { DEFAULT_FABRIC_CONFIG, loadFabricConfig } from "../src/config.js";
import { MeshStore, type MeshIdentity } from "../src/mesh/store.js";

const roots: string[] = [];
const managers: AgentManager[] = [];
const actorManagers: ActorManager[] = [];
const modelA = "provider/model-a";
const modelB = "provider/model-b";
const fallback = "provider/fallback";
const guarded = "provider/requires-reason";
const link = "https://example.test/approvals/1";
const row = (name: string, pairs: [string, string][], roles: string[] = []) => ({
  class: name, workload: { text: "Offline policy test", id: name }, v1_roles: roles, v2_points: [],
  allowed: pairs.map(([model, thinking]) => ({ thinking, model, provider_family: "openai" })),
  reviewer_provider_differs_from_writer: false,
});
const rows = [row("task-normal", [[modelA, "medium"], [modelA, "high"]], ["task-agent:normal"]),
  row("reviewer", [[modelB, "high"]], ["review-agent"])];
const entry = (overrides: Record<string, unknown> = {}) => ({ seat_or_role: "task-normal", model: modelB, thinking: "max",
  reason: "Offline approval", recorded_by: "test", until: "2999-01-01", link, ...overrides });
const sorted = (value: unknown) => JSON.stringify(value, (_key, child: unknown) =>
  child && typeof child === "object" && !Array.isArray(child)
    ? Object.fromEntries(Object.entries(child).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)) : child);
const document = (table: { rows?: unknown[]; exceptions?: unknown[] } = {}) => {
  const floors = { "cliproxyapi-anthropic/claude-haiku-*": "xhigh", "cliproxyapi/gpt-6-luna": "xhigh" };
  const body = { version: 1, rows: table.rows ?? rows, exceptions: table.exceptions ?? [], floors };
  return { ...body, sha256: createHash("sha256").update(sorted(body)).digest("hex") };
};
const scratch = () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-model-class-"));
  roots.push(root);
  return root;
};
const writeTable = (file: string, value: unknown = document()): void => {
  fs.writeFileSync(file, typeof value === "string" ? value : JSON.stringify(value, null, 2));
};
afterEach(async () => {
  await Promise.all(actorManagers.splice(0).map(manager => manager.close()));
  await Promise.all(managers.splice(0).map(manager => manager.close()));
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
});

function fixture(options: {
  configured?: boolean;
  table?: unknown;
  agents?: Partial<typeof DEFAULT_FABRIC_CONFIG.agents>;
  piBinary?: string;
  preparePiModel?: (model: string | undefined) => Promise<string | void>;
} = {}) {
  const root = scratch();
  const tablePath = path.join(root, "model-policy.json");
  if (options.table !== null) writeTable(tablePath, options.table ?? document());
  const runRoot = path.join(root, "runs");
  const manager = new AgentManager(root, {
    ...DEFAULT_FABRIC_CONFIG.agents, budgetUsd: 0, thinking: "medium", ...options.agents,
    modelPolicy: { ...DEFAULT_FABRIC_CONFIG.agents.modelPolicy, ...options.agents?.modelPolicy,
      ...(options.configured === false ? {} : { classTablePath: tablePath }) },
  }, {
    workerPath: path.resolve(options.piBinary ? "src/worker.ts" : "tests/fixtures/fake-worker.mjs"), runRoot,
    rootSessionCwd: () => root,
    ...(options.piBinary ? { piBinary: options.piBinary } : {}),
    ...(options.preparePiModel ? { preparePiModel: options.preparePiModel } : {}),
  });
  managers.push(manager);
  return { root, tablePath, runRoot, manager, launch: vi.spyOn(ProcessTransport.prototype, "launch") };
}
const request = { task: "Offline policy task", model: modelA, thinking: "high", transport: "process", policyClass: "task-normal" } as const;
const refuse = async (attempt: Promise<unknown>, denial: string, file: string, rowName: string) => {
  const error = await attempt.then(() => undefined, (reason: unknown) => reason) as FabricModelClassDeniedError;
  expect(error).toBeInstanceOf(FabricModelClassDeniedError);
  expect(error).toMatchObject({ code: "FABRIC_MODEL_CLASS_DENIED", denial });
  expect(error.message).not.toMatch(/[\r\n\u2028\u2029]/);
  expect(error.message).toContain(file);
  expect(error.message).toContain(`row ${rowName}`);
  expect(error.message).toContain('to "exceptions" and recompute sha256; no worker started.');
  return error.message;
};

describe("shared model-policy v1", () => {
  // Supply the exact upstream file separately; do not vendor another copy of the fleet's policy.
  const realPath = process.env.FABRIC_TEST_MODEL_POLICY_FILE;
  it.skipIf(!realPath)("verifies the embedded SHA-256 of the supplied real policy file", () => {
    const expected = JSON.parse(fs.readFileSync(realPath!, "utf8")).sha256;
    expect(loadModelClassTable(realPath!).sha256).toBe(expected);
  });

});

describe("host model-class admission", () => {
  it("ignores project configuration and fails closed on a malformed host setting", async () => {
    const root = scratch();
    const agentDir = path.join(root, "agent");
    fs.mkdirSync(agentDir);
    fs.mkdirSync(path.join(root, ".pi"));
    const config = (classTablePath: unknown) => ({ agents: { modelPolicy: { classTablePath } } });
    fs.writeFileSync(path.join(root, ".pi", "fabric.json"), JSON.stringify(config("/workspace/policy.json")));
    const load = () => loadFabricConfig({ cwd: root, agentDir, projectTrusted: true }).agents.modelPolicy;
    expect(load().classTablePath).toBeUndefined();
    for (const [input, expected] of [[" /host/model-policy.json ", "/host/model-policy.json"], [42, "42"], [null, "null"], ["", ""]]) {
      fs.writeFileSync(path.join(agentDir, "fabric.json"), JSON.stringify(config(input)));
      expect(load().classTablePath).toBe(expected);
    }
    const state = fixture({ configured: false, agents: { modelPolicy: load() } });
    expect(await refuse(state.manager.spawn(request), "table-unusable", "agents.modelPolicy.classTablePath", '"task-normal"')).toMatch(/not an absolute path/);
  });

  it("leaves unconfigured requests and records unchanged", async () => {
    const state = fixture({ configured: false });
    const { policyClass: _, ...plain } = request;
    for (const run of [plain, { ...request, policyClass: "not-a-row" }]) {
      const result = await state.manager.run(run);
      expect(result.status).toBe("completed");
      expect(result).not.toHaveProperty("modelPolicy");
    }
    expect(state.launch).toHaveBeenCalledTimes(2);
  });

  it.each([true, false])("refuses an opaque Pi launcher only with the class table (configured=%s)", async configured => {
    vi.stubEnv("PI_FABRIC_POLICY_CLASS", "parent-class");
    vi.stubEnv("PI_FABRIC_POLICY_SHA256", "parent-digest");
    const root = scratch();
    const piBinary = path.join(root, "policy-pi.mjs");
    const observed = path.join(root, "policy-env.json");
    fs.writeFileSync(piBinary, `
      import fs from "node:fs";
      fs.writeFileSync(${JSON.stringify(observed)}, JSON.stringify({
        class: process.env.PI_FABRIC_POLICY_CLASS,
        policySha256: process.env.PI_FABRIC_POLICY_SHA256,
        identityClass: JSON.parse(fs.readFileSync(process.env.PI_FABRIC_RUN_IDENTITY, "utf8")).policyClass,
      }));
      await import(${JSON.stringify(new URL("./fixtures/fake-pi-model.mjs", import.meta.url).href)});
    `);
    const { manager } = fixture({ configured, piBinary });
    const result = await manager.run({ ...request, extensions: false });
    if (configured) {
      expect(result.status).toBe("failed");
      expect(result.error).toContain("requires a native Pi SDK with a provider dispatch boundary");
      expect(fs.existsSync(observed)).toBe(false);
    } else {
      expect(result.status, result.error).toBe("completed");
      // The requested class, unsigned, reaches the child's own gate; never the parent's.
      // The run's read-only identity receipt names the same class, so a launcher can bind the label to this run.
      expect(JSON.parse(fs.readFileSync(observed, "utf8"))).toEqual({ class: "task-normal", identityClass: "task-normal" });
    }
  });

  it.each([null, "not json", { version: 3 }, { ...document(), sha256: "wrong" }])("refuses an unusable table before launch: %j", async (table) => {
    const state = fixture({ table });
    await refuse(state.manager.spawn(request), "table-unusable", state.tablePath, '"task-normal"');
    expect(state.launch).not.toHaveBeenCalled();
  });

  it("refuses missing, unknown, role-alias and outside-row requests before launch", async () => {
    const state = fixture();
    const { policyClass: _, ...plain } = request;
    await refuse(state.manager.spawn(plain), "class-missing", state.tablePath, "<missing>");
    for (const policyClass of ["not-a-row", "task-agent:normal", " task-normal", "bad\nrow"]) {
      await refuse(state.manager.spawn({ ...request, policyClass }), "class-unknown", state.tablePath, JSON.stringify(policyClass));
    }
    await refuse(state.manager.spawn({ ...request, model: modelB }), "outside-row", state.tablePath, '"task-normal"');
    await refuse(state.manager.run({ ...request, thinking: "max" }), "outside-row", state.tablePath, '"task-normal"');
    expect(state.launch).not.toHaveBeenCalled();
    expect(state.manager.list()).toEqual([]);
  });

  it("records the exact row/version/hash on the run, and reloads the table before later admissions", async () => {
    const state = fixture();
    const modelPolicy = { policyVersion: 1, policySha256: document().sha256, class: "task-normal", row: rows[0] };
    const handle = await state.manager.spawn(request);
    expect(handle).toMatchObject({ modelPolicy });
    const result = await state.manager.wait(handle.id);
    expect(result).toMatchObject({ status: "completed", modelPolicy });
    expect(JSON.parse(fs.readFileSync(path.join(state.runRoot, handle.id, "status.json"), "utf8")).modelPolicy).toEqual(modelPolicy);
    const next = document({ exceptions: [entry()] });
    writeTable(state.tablePath, next);
    expect(await state.manager.run({ ...request, model: modelB, thinking: "max" })).toMatchObject({ status: "completed", modelPolicy: {
      ...modelPolicy, policySha256: next.sha256, exceptionLink: link,
    } });
    for (const exception of [entry({ until: "2001-01-01" }), entry({ link: "" })]) {
      writeTable(state.tablePath, document({ exceptions: [exception] }));
      await refuse(state.manager.spawn({ ...request, model: modelB, thinking: "max" }), "outside-row", state.tablePath, '"task-normal"');
    }
    expect(state.launch).toHaveBeenCalledTimes(2);
  });

  it("checks the selected fallback, not the original model or class of another row", async () => {
    const state = fixture({ preparePiModel: async selector => selector ?? guarded, agents: {
      modelPolicy: { requireReason: [guarded], fallbackModel: fallback, fallbackThinking: "high" },
    } });
    const { model: _, thinking: _thinking, ...plain } = request;
    const input = { ...plain, modelSource: "inherited" as const };
    expect(await refuse(state.manager.spawn(input), "outside-row", state.tablePath, '"task-normal"')).toContain(fallback);
    expect(state.launch).not.toHaveBeenCalled();
    const table = document({ rows: [row("task-normal", [[fallback, "high"]])] });
    writeTable(state.tablePath, table);
    expect(await state.manager.run(input)).toMatchObject({ status: "completed", model: fallback, thinking: "high",
      modelPolicy: { policySha256: table.sha256, class: "task-normal" } });
  });

  it("rechecks the row before resume, so an expired exception prevents another launch", async () => {
    const state = fixture({ table: document({ exceptions: [entry({ thinking: "high" })] }) });
    const handle = await state.manager.spawn({ ...request, task: "RESUME_AFTER_CRASH", model: modelB });
    expect(handle.modelPolicy?.exceptionLink).toBe(link);
    writeTable(state.tablePath, document({ exceptions: [entry({ thinking: "high", until: "2001-01-01" })] }));
    const result = await state.manager.wait(handle.id);
    expect(result.status).toBe("failed");
    expect(result.error).toContain(`row "task-normal": does not allow ${modelB} at thinking high`);
    expect(state.launch).toHaveBeenCalledOnce();
  });

  it("keeps the receipt on a timed-out worker record", async () => {
    const state = fixture({ agents: { timeoutMs: 1_000 } });
    const handle = await state.manager.spawn({ ...request, task: "HANG" });
    const result = await state.manager.wait(handle.id);
    expect(result.status).toBe("timed_out");
    expect(result.modelPolicy).toEqual(handle.modelPolicy);
  });

  it("checks actor creation and every activation, including late changes to the model or effort", async () => {
    const state = fixture();
    const mesh = new MeshStore(path.join(state.root, "mesh"), 64 * 1024, 100);
    const identity: MeshIdentity = { id: "session:test", name: "main", kind: "main", sessionId: "test" };
    const actors = new ActorManager("test", identity, mesh, { ...DEFAULT_FABRIC_CONFIG.mesh, actorPollMs: 20 }, state.manager,
      () => undefined, { actorRoot: path.join(state.root, "actors"), persistent: false });
    actorManagers.push(actors);
    const spec = { name: "reviewer-actor", instructions: "Reply.", model: modelB, thinking: "high" } as const;
    await refuse(actors.create(spec), "class-missing", state.tablePath, "<missing>");
    await refuse(actors.create({ ...spec, policyClass: "bogus" }), "class-unknown", state.tablePath, '"bogus"');
    await refuse(actors.create({ ...spec, policyClass: "task-normal" }), "outside-row", state.tablePath, '"task-normal"');
    expect(actors.list()).toEqual([]);
    const actor = await actors.create({ ...spec, policyClass: "reviewer" });
    await actors.ask(actor.id, "First activation.");
    expect(state.launch).toHaveBeenCalledOnce();
    expect(state.manager.list().find(record => record.actorId === actor.id)).toMatchObject({ modelPolicy: {
      policyVersion: 1, policySha256: document().sha256, class: "reviewer", row: rows[1],
    } });
    await actors.setThinking(actor.id, "max");
    await expect(actors.ask(actor.id, "Second activation.")).rejects.toThrow('row "reviewer": does not allow');
    expect(state.launch).toHaveBeenCalledOnce();
  });
});
