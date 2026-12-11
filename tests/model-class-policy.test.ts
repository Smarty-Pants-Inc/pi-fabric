import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ActorManager } from "../src/actors/manager.js";
import { AgentManager } from "../src/agents/manager.js";
import { checkModelClass, FabricModelClassDeniedError, loadModelClassTable } from "../src/agents/model-class-policy.js";
import { checkPolicy, matchingModelClassException, parseModelClassTable, taskTier } from "../src/agents/model-class-table.js";
import { ProcessTransport } from "../src/agents/transports/process-transport.js";
import { DEFAULT_FABRIC_CONFIG, loadFabricConfig } from "../src/config.js";
import { MeshStore, type MeshIdentity } from "../src/mesh/store.js";
import { AGENTS_ACTION_DESCRIPTORS as agentsActions } from "../src/providers/agents-actions.js";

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
const document = (table: { rows?: unknown[]; floors?: unknown; exceptions?: unknown[] } = {}) => {
  const body = { rows: table.rows ?? rows, exceptions: table.exceptions ?? [] };
  return { version: 1, ...body, floors: table.floors ?? {}, sha256: createHash("sha256").update(sorted(body)).digest("hex") };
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
  it("verifies the Python UTF-8 digest, including non-ASCII, code-point key ordering and numbers", () => {
    // Computed with json.dumps(sort_keys=True, separators=(",", ":"), ensure_ascii=False).
    const sha256 = "784684f7c89044ee2b99f809707f6d5569933ac78c2641bdd4266a41a0ddb12c";
    const text = `{"version":1,"sha256":"${sha256}","floors":{},"exceptions":[],"rows":[{
      "class":"task-normal","workload":{"text":"café 🧪","id":"task-normal"},"v1_roles":["task-agent:normal"],
      "v2_points":[1.0,1e-7,9007199254740993,{"10":"ten","2":"two","\\ue000":"bmp","𐀀":"astral"}],
      "allowed":[{"model":"${modelA}","thinking":"high","provider_family":"openai"}],
      "reviewer_provider_differs_from_writer":false}]}`;
    expect(parseModelClassTable(text).sha256).toBe(sha256);
    expect(parseModelClassTable(text.replace("café", "caf\\u00e9")).sha256).toBe(sha256);
    expect(() => parseModelClassTable(text.replace("café", "cafe"))).toThrow(/sha256 mismatch/);
  });

  // Supply the exact upstream file separately; do not vendor another copy of the fleet's policy.
  const realPath = process.env.FABRIC_TEST_MODEL_POLICY_FILE;
  it.skipIf(!realPath)("verifies the embedded SHA-256 of the supplied real policy file", () => {
    const expected = JSON.parse(fs.readFileSync(realPath!, "utf8")).sha256;
    expect(loadModelClassTable(realPath!).sha256).toBe(expected);
  });

  it("selects an explicit class literally, even if its name is also a legacy role selector", () => {
    const literal = row("task-agent", [[modelB, "high"]]);
    const table = { ...parseModelClassTable(JSON.stringify(document({ rows: [rows[0], literal] }))), path: "/policy.json" };
    expect(checkPolicy(table, "task-agent", undefined, modelA, "high")[2]).toEqual(rows[0]);
    expect(checkModelClass(table, "task-agent", modelB, "high").row).toEqual(literal);
    expect(() => checkModelClass(table, "task-agent", modelA, "high")).toThrow(/does not allow/);
  });

  it("refuses duplicate JSON keys, ambiguous seat aliases and unknown schemas", () => {
    const text = JSON.stringify(document());
    expect(() => parseModelClassTable(text.replace('"version":1', '"version":1,"versi\\u006fn":1'))).toThrow(/duplicate policy key/);
    expect(() => parseModelClassTable(text.replace('"version":1', '"version":1.0'))).toThrow(/invalid model policy schema/);
    expect(() => parseModelClassTable(text.replace('"version":1', '"version":2'))).toThrow(/invalid model policy schema/);
    expect(() => parseModelClassTable(JSON.stringify(document({ rows: [...rows, row("duplicate", [[modelA, "max"]], ["task-agent:normal"])] }))))
      .toThrow(/ambiguous model policy row/);
  });

  it("matches Python's exact seat and pair rules, all glob floors, and the inclusive UTC expiry", () => {
    const tiers = [rows[0]!, row("task-complex", [[modelA, "xhigh"]], ["task-agent:complex"]),
      row("task-simple", [[modelB, "max"]], ["task-agent:simple"]), row("task-delicate", [[modelB, "xhigh"]], ["task-agent:delicate"])];
    const today = new Date("2026-12-10T23:59:59Z");
    const grant = entry({ seat_or_role: "task-agent:normal", until: "2026-12-10", link: "approval reference" });
    const table = parseModelClassTable(JSON.stringify(document({ rows: tiers, floors: { "provider/*": "high", "provider/model-[!a]": "xhigh" },
      exceptions: [null, entry({ link: "" }), entry({ until: "2999-02-29" }), entry({ until: "29991211" }), grant] })));
    expect(checkPolicy(table, "task-agent", undefined, modelA, "high", today)).toEqual([true, "", tiers[0]]);
    expect(checkPolicy(table, "task-agent", "complex", modelA, "xhigh", today)[0]).toBe(true);
    expect(checkPolicy(table, "task-normal", "normal", modelA, "high", today)).toEqual([false,
      `MODEL POLICY: task-normal/normal may not run ${modelA} high; allowed: none (unexpected tier for role or class); table: setup/models/model-policy.json row unresolved; exception: add one with link+until`, undefined]);
    expect(checkPolicy(table, "task-normal", undefined, modelA, "medium", today)).toEqual([false,
      `MODEL POLICY: task-normal/- may not run ${modelA} medium; allowed: ${modelA} high; table: setup/models/model-policy.json row task-normal; exception: add one with link+until`, tiers[0]]);
    expect(checkPolicy(table, "task-normal", undefined, modelA.toUpperCase(), "high", today)[0]).toBe(false);
    expect(checkPolicy(table, "task-normal", undefined, `${modelA} `, "high", today)[0]).toBe(false);
    expect(checkPolicy(table, "task-normal", undefined, modelA, "HIGH", today)[0]).toBe(false);
    expect(matchingModelClassException(table, "task-agent", undefined, modelB, "max", today)).toEqual(grant);
    expect(checkPolicy(table, "task-agent", undefined, modelB, "max", today)[0]).toBe(true);
    expect(checkPolicy(table, "task-agent", undefined, modelB, "max", new Date("2026-12-11"))[0]).toBe(false);
    expect(checkPolicy(table, "task-normal", undefined, modelB, "max", today)[0]).toBe(false);
    const strict = parseModelClassTable(JSON.stringify(document({ rows: tiers, floors: { "provider/model-[a-z]": "max" },
      exceptions: [entry({ thinking: "high" })] })));
    expect(matchingModelClassException(strict, "task-normal", undefined, modelB, "high", today)).toBeUndefined();
    expect(taskTier(strict, modelA, "xhigh")).toBe("complex"); // legacy inference ignores floors
    expect(taskTier(strict, modelB, "max")).toBe("simple");
    // Python discards the reversed b-a range, leaving [!] as a negated empty set.
    const reversed = parseModelClassTable(JSON.stringify(document({ floors: { "provider/model-[b-a!]": "max" } })));
    expect(checkPolicy(reversed, "task-normal", undefined, modelA, "high", today)[0]).toBe(false);
  });

  it("offers a policyClass string on spawn, run, create and handoff", () => {
    for (const name of ["spawn", "run", "create", "handoff"]) {
      const schema = agentsActions.find(action => action.name === name)!.inputSchema as { properties: Record<string, unknown> };
      expect(schema.properties.policyClass, name).toMatchObject({ type: "string" });
    }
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

  it.each([true, false])("exports only admitted policy facts to the Pi child (configured=%s)", async configured => {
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
      }));
      await import(${JSON.stringify(new URL("./fixtures/fake-pi-model.mjs", import.meta.url).href)});
    `);
    const { manager } = fixture({ configured, piBinary });
    const result = await manager.run({ ...request, extensions: false });
    expect(result.status, result.error).toBe("completed");
    expect(JSON.parse(fs.readFileSync(observed, "utf8"))).toEqual(configured
      ? { class: request.policyClass, policySha256: document().sha256 }
      : {});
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
