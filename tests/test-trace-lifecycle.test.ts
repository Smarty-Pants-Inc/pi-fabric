import { spawnSync } from "node:child_process";
import fs from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join, relative } from "node:path";
import { isMainThread } from "node:worker_threads";
import { afterAll, expect, it } from "vitest";

// One trace per real Vitest invocation: a recognized sibling must not mask a lost file.
const cases = {
  kill: "main-followups/journal.json.delivered",
  refusal: "main-followups/journal.json",
  failure: "main-followups/successors/peer.json",
  pass: "followups.json.partial",
};
const mode = process.env.FABRIC_TRACE_PROBE as keyof typeof cases | undefined;
if (mode) {
  const base = dirname(tmpdir());
  if (!isMainThread || !process.send || !basename(base).startsWith("trace-probe-")
    || base !== process.env.FABRIC_TEST_TRACE_DIR) throw new Error("Expected an isolated probe fork");
  const fixture = join(process.env.PI_FABRIC_MESH_ROOT!, "attempt-one", "before-crash");
  const file = join(fixture, cases[mode]);
  it("writes the trace before the failure point", () => {
    fs.mkdirSync(dirname(file), { recursive: true });
    fs.writeFileSync(file, Buffer.from([0xff]));
    fs.writeFileSync(join(base, "original-path"), relative(base, file), { flag: "wx" });
    if (mode === "kill") process.kill(process.pid, "SIGKILL");
    if (mode === "failure") throw new Error("synthetic failure");
    if (mode === "refusal") {
      // A nonexistent, undecodable name inside our own fixture makes the real guard refuse.
      const invalid = Buffer.concat([Buffer.from(join(fixture, "absent-")), Buffer.from([0xff])]);
      try { fs.rmSync(invalid); } finally { fs.unlinkSync(file); }
    }
  });
  afterAll(() => {
    fs.rmSync(file, { force: true });
    fs.rmSync(fixture, { recursive: true, force: true });
    fs.writeFileSync(join(base, "after-all"), "");
  });
} else {
  it.each(Object.keys(cases))("retains the original path after Vitest %s and teardown", scenario => {
    const base = fs.realpathSync(fs.mkdtempSync(join(tmpdir(), "trace-probe-")));
    const result = spawnSync("bunx", ["vitest", "run", "tests/test-trace-lifecycle.test.ts"], {
      env: { ...process.env, TMPDIR: base, TMP: base, TEMP: base, FABRIC_TEST_TRACE_DIR: base,
        FABRIC_TRACE_PROBE: scenario, CI: "false", GITHUB_ACTIONS: "false", RUNNER_TEMP: "" },
      encoding: "utf8", timeout: 15_000,
    });
    const output = result.stdout + result.stderr;
    expect(result.error).toBeUndefined();
    expect(result.status, output).toBe(scenario === "pass" ? 0 : 1);
    if (scenario === "kill") expect(output).toContain("Worker exited unexpectedly");
    if (scenario === "refusal") expect(output).toContain("test deletion outside private temp");
    if (scenario === "failure") expect(output).toContain("synthetic failure");
    expect(fs.existsSync(join(base, "after-all"))).toBe(scenario !== "kill");
    const file = fs.readFileSync(join(base, "original-path"), "utf8");
    expect(fs.statSync(join(base, file)).size).toBe(1);
  }, 20_000);
}
