import { spawnSync } from "node:child_process";
import fs from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join, relative } from "node:path";
import { isMainThread } from "node:worker_threads";
import { afterAll, afterEach, beforeAll, describe, expect, it, onTestFinished } from "vitest";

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
  const retire = () => {
    const root = fs.mkdtempSync(join(tmpdir(), "scope-"));
    const file = join(root, "session.jsonl");
    fs.writeFileSync(file, "");
    const { dev, ino } = fs.lstatSync(file, { bigint: true });
    fs.rmSync(root, { recursive: true, force: true });
    if (fs.existsSync(root)) return false;
    const pinned = fs.readdirSync(tmpdir()).some(name => {
      if (!name.startsWith("kept-")) return false;
      const entry = fs.lstatSync(join(tmpdir(), name, basename(root), basename(file)), { bigint: true, throwIfNoEntry: false });
      return entry?.dev === dev && entry.ino === ino;
    });
    if (!pinned) throw new Error("Live removal lost the original inode");
    return true;
  };
  const collection = retire();
  // This callback is registered at module scope but runs during the test.
  let resume!: () => void;
  const continuation = new Promise<void>(resolve => { resume = resolve; }).then(retire);
  let setup: boolean;
  beforeAll(() => { setup = retire(); });
  describe("live fixture setup", () => {
    let nested: boolean;
    beforeAll(() => { nested = retire(); });
    afterAll(() => { expect(retire()).toBe(false); });
    it("does not report a successful live removal while leaving a tree behind", async () => {
      resume();
      expect({ collection, setup, nested, continuation: await continuation, body: retire() }).toEqual({
        collection: true, setup: true, nested: true, continuation: true, body: true,
      });
    });
  });

  describe.sequential("escaped callbacks stay live", () => {
    // The sentinel is an empty file. Resume the original chains, not a new
    // callback in the observing test's scope. No timing race between cases.
    let release!: () => void;
    const ready = new Promise<void>(resolve => { release = resolve; });
    const delayed: Promise<boolean>[] = [];
    beforeAll(() => {
      delayed.push(new Promise(resolve => setTimeout(() => resolve(ready.then(retire)), 0)));
    });
    afterEach(async () => {
      await Promise.resolve();
      expect(retire()).toBe(false);
    });
    it("starts work in a previous test and its finish hook", () => {
      delayed.push(ready.then(retire));
      onTestFinished(() => {
        expect(retire()).toBe(false);
        delayed.push(ready.then(retire));
      });
    });
    it("really removes from a setup timer, finished contexts and finally", async () => {
      try {
        release();
        expect(await Promise.all(delayed)).toEqual([true, true, true]);
      } finally { expect(retire()).toBe(true); }
    });
  });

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
