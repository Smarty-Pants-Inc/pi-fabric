import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import { AgentManager } from "../src/agents/manager.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { rmTempSync } from "./fixtures/temp-cleanup.js";

const workerPath = path.resolve("dist/worker.js");
const nativeFallbackCli = process.env.FABRIC_TEST_PI_NATIVE_FALLBACK_CLI;
const piBinary = nativeFallbackCli ?? path.resolve("node_modules/@earendil-works/pi-coding-agent/dist/cli.js");
const allowed = "dispatch-probe/allowed";
const other = "dispatch-probe/other";
const virtual = "dispatch-probe/virtual";
const roots: string[] = [];
const managers: AgentManager[] = [];
afterEach(async () => {
  await Promise.all(managers.splice(0).map(manager => manager.close()));
  vi.unstubAllEnvs();
  for (const root of roots.splice(0)) rmTempSync(root);
});

async function run(scenario: string, configured = true, model = allowed, runner: "pi" | "pi-durable" = "pi") {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-dispatch-policy-"));
  roots.push(root);
  const agentDir = path.join(root, "agent");
  const runRoot = path.join(root, "runs");
  const traceFile = path.join(root, "provider.txt");
  const factsFile = path.join(root, "policy-facts.json");
  const tablePath = path.join(agentDir, "model-policy.json");
  fs.mkdirSync(agentDir);
  fs.writeFileSync(traceFile, "");
  fs.writeFileSync(path.join(agentDir, "settings.json"), JSON.stringify({
    extensions: [path.resolve("tests/fixtures/model-class-dispatch-provider.ts")],
    compaction: { enabled: false },
    defaultThinkingLevel: "high",
    retry: { enabled: true, maxRetries: 1, baseDelayMs: 10,
      ...(scenario === "native-fallback" ? { fallbackModel: other, maxRetries: 0 } : {}) },
    enableInstallTelemetry: false,
  }));
  const table = {
    version: 1,
    rows: [{ class: "task-normal", workload: { id: "task-normal", text: "Dispatch probe" }, v1_roles: [], v2_points: [],
      allowed: [allowed, virtual].map(model => ({ model, thinking: "high", provider_family: "openai" })),
      reviewer_provider_differs_from_writer: false }],
    exceptions: [], floors: { "cliproxyapi-anthropic/claude-haiku-*": "xhigh", "cliproxyapi/gpt-6-luna": "xhigh" },
  };
  const canonical = JSON.stringify(table, (_key, value) => value && typeof value === "object" && !Array.isArray(value)
    ? Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]])) : value);
  const policySha256 = createHash("sha256").update(canonical).digest("hex");
  fs.writeFileSync(tablePath, JSON.stringify({ ...table, sha256: policySha256 }));
  vi.stubEnv("PI_CODING_AGENT_DIR", agentDir);
  vi.stubEnv("PI_OFFLINE", "1");
  vi.stubEnv("PI_FABRIC_POLICY_CLASS", "parent-class");
  vi.stubEnv("PI_FABRIC_POLICY_SHA256", "parent-digest");
  vi.stubEnv("DISPATCH_PROBE_TRACE", traceFile);
  vi.stubEnv("DISPATCH_PROBE_POLICY_FACTS", factsFile);
  vi.stubEnv("DISPATCH_PROBE_SCENARIO", scenario);
  const manager = new AgentManager(root, {
    ...DEFAULT_FABRIC_CONFIG.agents, runner, timeoutMs: 20_000, budgetUsd: 0,
    modelPolicy: { ...DEFAULT_FABRIC_CONFIG.agents.modelPolicy, ...(configured ? { classTablePath: tablePath } : {}) },
  }, { workerPath, piBinary, runRoot, fullCodeMode: false, fabricExtensionPath: path.resolve("dist/index.js") });
  managers.push(manager);
  const result = await manager.run({ task: "offline dispatch probe", model, thinking: "high", policyClass: "task-normal", transport: "process", extensions: true });
  const status = JSON.parse(fs.readFileSync(path.join(runRoot, result.id, "status.json"), "utf8"));
  const trace = fs.readFileSync(traceFile, "utf8").trim().split("\n").filter(Boolean);
  const policyFacts = fs.existsSync(factsFile) ? JSON.parse(fs.readFileSync(factsFile, "utf8")) : undefined;
  return { result, status, trace, policyFacts, policySha256 };
}

// Deciding runs: compare real provider entry and the durable receipt on the
// same worker path. A provider entry outside the admitted pair is the fault,
// even if the worker subsequently fails. Unset and same-pair runs are controls.
it.each([
  { scenario: "effort", model: allowed, attempted: `${allowed}:low`, expected: [] },
  { scenario: "model", model: allowed, attempted: `${other}:high`, expected: [] },
  { scenario: "extension-fallback", model: allowed, attempted: `${other}:high`, expected: [`${allowed}:high`] },
  { scenario: "direct-fallback", model: allowed, attempted: `${other}:high`, expected: [`${allowed}:high`] },
  { scenario: "provider-fallback", model: allowed, attempted: "dispatch-backup/other:high", expected: [`${allowed}:high`] },
  { scenario: "virtual", model: virtual, attempted: `${other}:low`, expected: [] },
])("refuses $scenario drift before the provider receives the prompt", async ({ scenario, model, attempted, expected }) => {
  const { result, status, trace } = await run(scenario, true, model);
  expect(trace, `worker ${result.status}: ${result.error ?? `reported ${result.model}:${result.thinking}`}`).toEqual(expected);
  expect(result.status).toBe("failed");
  expect(result.error).toContain(attempted);
  expect(status.status).toBe("failed");
  const dispatched = expected.length ? { model: allowed, thinking: "high" } : undefined;
  expect(status.modelPolicy?.dispatched).toEqual(dispatched);
  expect(result.modelPolicy?.dispatched).toEqual(dispatched);
}, 30_000);

it("does not change dispatch without the class table", async () => {
  const { result, trace, policyFacts } = await run("effort", false);
  // The requested class reaches the child's own gate, unsigned; never the parent's.
  expect(policyFacts).toEqual({ class: "task-normal" });
  expect(trace, result.error).toEqual([`${allowed}:low`]);
  expect(result.status).toBe("completed");
  expect(result.modelPolicy).toBeUndefined();
}, 30_000);

it("allows a retry on the same pair", async () => {
  const { result, status, trace, policyFacts, policySha256 } = await run("retry");
  expect(policyFacts).toEqual({ class: "task-normal", policySha256 });
  expect(trace, result.error).toEqual([`${allowed}:high`, `${allowed}:high`]);
  for (const record of [result, status]) expect(record).toMatchObject({ status: "completed", model: allowed, thinking: "high",
    modelPolicy: { class: "task-normal", dispatched: { model: allowed, thinking: "high" } } });
}, 30_000);

it.each(["steady", "effort"])("applies the same dispatch pin to the durable Pi runner: %s", async scenario => {
  const { result, status, trace } = await run(scenario, true, allowed, "pi-durable");
  expect(trace, `${result.error}\n${result.stderr}`).toEqual(scenario === "effort" ? [] : [`${allowed}:high`]);
  expect(result.status, `${result.error}\n${result.stderr}`).toBe(scenario === "effort" ? "failed" : "completed");
  expect(result.modelPolicy?.dispatched).toEqual(scenario === "effort" ? undefined : { model: allowed, thinking: "high" });
  expect(status.modelPolicy?.dispatched).toEqual(result.modelPolicy?.dispatched);
}, 30_000);

// The locked public Pi version predates retry.fallbackModel. Supply a Pi CLI
// that implements it to verify the native route as well as the extension route.
if (nativeFallbackCli) it("refuses Pi retry.fallbackModel after provider error", async () => {
  const { result, trace } = await run("native-fallback");
  expect(trace, `worker ${result.status}: ${result.error ?? `reported ${result.model}:${result.thinking}`}`).toEqual([`${allowed}:high`]);
  expect(result.status).toBe("failed");
  expect(result.error).toContain(`${other}:high`);
  expect(result.modelPolicy?.dispatched).toEqual({ model: allowed, thinking: "high" });
}, 30_000);
