import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import type { spawnDetached } from "../../src/agents/transports/process-utils.js";

export type SpawnWorker = typeof spawnDetached;
export const delay = (ms: number): Promise<void> => new Promise(resolve => setTimeout(resolve, ms));
export const until = async (condition: () => boolean, message: string): Promise<void> => {
  const deadline = Date.now() + 5_000;
  while (!condition() && Date.now() < deadline) await delay(20);
  assert.ok(condition(), message);
};
export const birth = (pid: number): { started: string; state: string } | undefined => {
  try {
    const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
    const fields = stat.slice(stat.lastIndexOf(")") + 2).trim().split(/\s+/);
    return { started: fields[19]!, state: fields[0]! };
  } catch (error) {
    if (["ENOENT", "ESRCH"].includes((error as NodeJS.ErrnoException).code ?? "")) return undefined;
    throw error;
  }
};

/** Call-through counters on actual procfs IO, not a simulated process snapshot. */
export const countProc = async (operation: () => Promise<unknown>) => {
  const read = fs.readFileSync, readdir = fs.readdirSync;
  let stats = 0, censuses = 0;
  fs.readFileSync = ((...args: Parameters<typeof fs.readFileSync>) => {
    if (/^\/proc\/\d+\/stat$/.test(String(args[0]))) stats++;
    return read(...args);
  }) as typeof fs.readFileSync;
  fs.readdirSync = ((...args: Parameters<typeof fs.readdirSync>) => {
    if (String(args[0]) === "/proc") censuses++;
    return readdir(...args);
  }) as typeof fs.readdirSync;
  try { await operation(); return { stats, censuses }; }
  finally { fs.readFileSync = read; fs.readdirSync = readdir; }
};

/** The scoped branch uses the existing exec-in-place backend fixture shape.
 * It deliberately cannot manufacture a cgroup receipt in the caller's scope. */
export const scopeFixture = (root: string) => {
  const executable = path.join(root, "scope-backend");
  fs.writeFileSync(executable, '#!/bin/sh\nwhile [ "$1" != "--" ]; do shift; done\nshift\nexec "$@"\n', { mode: 0o700 });
  return { executable, slice: "fixture.slice", warn: (reason: string) => { throw new Error(reason); } };
};

/** A real worker -> detached child -> grandchild tree, with ready files. Both
 * children survive primary close. Stop must freshly census and join them. */
export const realObservation = async (spawnWorker: SpawnWorker, scoped = false) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "idle-process-observation-"));
  const worker = path.join(root, "worker.mjs"), childFile = path.join(root, "child.mjs");
  fs.writeFileSync(childFile, `import fs from "node:fs"; import {spawn} from "node:child_process";
const child = spawn("/bin/sleep", ["120"], {stdio:"ignore"});
process.on("SIGTERM", () => {});
fs.writeFileSync("descendants.json", JSON.stringify([process.pid, child.pid]));
setInterval(() => {}, 1000);`);
  fs.writeFileSync(worker, `import {spawn} from "node:child_process";
spawn(process.execPath, [${JSON.stringify(childFile)}], {detached:true, stdio:"ignore"});
setInterval(() => {}, 1000);`);
  let handle: Awaited<ReturnType<SpawnWorker>> | undefined;
  try {
    handle = await spawnWorker(worker, [], root, undefined, undefined, scoped ? scopeFixture(root) : undefined, 100);
    await until(() => fs.existsSync(path.join(root, "descendants.json")), "real grandchild ready");
    const descendants = (JSON.parse(fs.readFileSync(path.join(root, "descendants.json"), "utf8")) as number[])
      .map(pid => ({ pid, started: birth(pid)!.started }));
    const observation = await countProc(async () => {
      for (let n = 0; n < 4; n++) assert.equal(await handle!.isAlive(), true);
    });
    // Churn loses a retained anchor and reparents its child. One full census
    // must recover the obligation; the next stable walk must narrow again.
    process.kill(descendants[0]!.pid, "SIGKILL");
    await until(() => {
      const now = birth(descendants[0]!.pid);
      return !now || now.started !== descendants[0]!.started || ["Z", "X"].includes(now.state);
    }, "detached parent exited");
    const churn = await countProc(async () => { assert.equal(await handle!.isAlive(), true); });
    assert.ok(churn.censuses > 0, "lost anchor falls back to the conservative census");
    const stableOrphan = await countProc(async () => { assert.equal(await handle!.isAlive(), true); });
    // Exit and stop are authority paths, never allowed to use the narrow view.
    process.kill(handle.pid, "SIGTERM");
    await handle.primaryExit;
    const exit = await countProc(async () => { assert.equal(await handle!.isAlive(), true, "grandchild outlives primary exit"); });
    const stop = await countProc(() => handle!.stop());
    await handle.closed;
    assert.equal(await handle.isAlive(), false, "tree is empty after stop");
    for (const value of descendants) {
      const now = birth(value.pid);
      assert.ok(!now || now.started !== value.started || ["Z", "X"].includes(now.state), `owned descendant ${value.pid} stopped`);
    }
    assert.ok(exit.censuses > 0, "exit confirmation retains the full census");
    assert.ok(stop.censuses > 0, "stop/signals retain the full census");
    assert.equal(handle.lostContact(), undefined);
    return { scoped, observations: 4, observation, churn, stableOrphan, exit, stop, descendants: descendants.length };
  } finally {
    // The real transport owns every spawned group, also if an assertion fails.
    if (handle) { await handle.stop(); await handle.closed; }
    fs.rmSync(root, { recursive: true, force: true });
  }
};
