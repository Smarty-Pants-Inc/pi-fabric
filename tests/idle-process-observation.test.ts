import { describe, expect, it } from "vitest";
import { spawnDetached } from "../src/agents/transports/process-utils.js";
import { spawnDetached as spawnLegacy } from "../src/agents/transports/process-utils-legacy.js";
import { realObservation } from "./helpers/idle-process-observation.js";

// Keep: idle observation must scale with the owned tree, without changing fresh
// stop/signal/exit custody. Real procfs, child processes and directory reads.
describe.skipIf(process.platform !== "linux")("ordinary process-worker observation", () => {
  it.each(["legacy", "unscoped", "scoped"] as const)("walks only owned descendants (%s)", async mode => {
    const result = await realObservation(mode === "legacy" ? spawnLegacy : spawnDetached, mode === "scoped");
    expect(result.observation.censuses).toBe(0);
    expect(result.observation.stats).toBeLessThan(80);
    expect(result.churn.censuses).toBeGreaterThan(0);
    expect(result.stableOrphan.censuses).toBe(0);
    expect(result.exit.censuses).toBeGreaterThan(0);
    expect(result.stop.censuses).toBeGreaterThan(0);
    expect(result.descendants).toBe(2);
  }, 20_000);
});
