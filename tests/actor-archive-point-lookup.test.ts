import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AgentManager } from "../src/agents/manager.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { checkArchiveLookup } from "./helpers/actor-archive-point-lookup.js";

// Keep: ordinary lastRunId recovery must not census unrelated runs, while all
// existing ownership, path, size and marker validation remains unchanged.
describe("actor archive known-run lookup", () => {
  afterEach(() => vi.unstubAllEnvs());
  it("uses a point lookup with the same candidate validation as bulk recovery", async () => {
    for (const key of ["PI_FABRIC_DEPTH", "PI_FABRIC_BUDGET", "PI_FABRIC_BUDGET_FILE", "PI_FABRIC_BUDGET_ID",
      "PI_FABRIC_ACTOR_SESSION_FILE", "PI_FABRIC_RUN_ROOT"]) vi.stubEnv(key, undefined);
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "actor-archive-point-"));
    const runRoot = path.join(root, "runs");
    const agents = new AgentManager(root, { ...DEFAULT_FABRIC_CONFIG.agents, budgetUsd: 0, retainRuns: true,
      sessionExport: false, extensions: false }, { runRoot });
    try {
      fs.mkdirSync(runRoot, { recursive: true, mode: 0o700 });
      const result = checkArchiveLookup(runRoot, agents);
      expect(result.pointAPI).toBe(true);
      expect(result.known.scans).toBe(0);
      expect(result.known.stats).toBe(3);
    } finally { await agents.close(); fs.rmSync(root, { recursive: true, force: true }); }
  });
});
